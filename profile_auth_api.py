import json
import os
import re
import uuid
import secrets
import time
import threading

from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen


SUPABASE_PUBLIC_KEY = (
    "sb_publishable_3bKiIeuQq_yVrNK59Bk96A_9Y31q8hI"
)


class ProfileAuthError(Exception):
    pass


_RATE_LIMITS = {}
_RATE_LOCK = threading.Lock()


def _check_rate_limit(handler, key, maximum, window):
    now = time.monotonic()
    address = getattr(handler, "client_address", ("unknown",))[0]
    bucket = str(address) + ":" + str(key)

    with _RATE_LOCK:
        attempts = [
            stamp for stamp in _RATE_LIMITS.get(bucket, [])
            if now - stamp < window
        ]

        if len(attempts) >= maximum:
            raise ProfileAuthError("too_many_requests")

        attempts.append(now)
        _RATE_LIMITS[bucket] = attempts

        # Keep the in-memory limiter bounded.
        if len(_RATE_LIMITS) > 5000:
            expired = [
                name for name, stamps in _RATE_LIMITS.items()
                if not stamps or now - stamps[-1] >= 3600
            ]
            for name in expired[:2500]:
                _RATE_LIMITS.pop(name, None)


def _config():
    base = os.environ.get("SUPABASE_URL", "").rstrip("/")
    secret = os.environ.get("SUPABASE_SECRET_KEY", "")

    if not base or not secret:
        raise ProfileAuthError("authentication_service_unavailable")

    return base, secret


def _request(url, method="GET", payload=None, headers=None):
    body = None

    if payload is not None:
        body = json.dumps(payload).encode("utf-8")

    request_headers = {
        "Content-Type": "application/json",
        "Accept": "application/json",
    }

    if headers:
        request_headers.update(headers)

    request = Request(
        url,
        data=body,
        headers=request_headers,
        method=method,
    )

    try:
        with urlopen(request, timeout=20) as response:
            raw = response.read().decode("utf-8")
            return json.loads(raw) if raw else {}

    except HTTPError as error:
        try:
            details = json.loads(
                error.read().decode("utf-8")
            )
        except Exception:
            details = {}

        return {
            "_http_error": error.code,
            "_details": details,
        }

    except (URLError, TimeoutError):
        raise ProfileAuthError("authentication_service_unavailable")


def _service_headers(secret):
    return {
        "apikey": secret,
        "Authorization": "Bearer " + secret,
    }


def _public_headers():
    return {
        "apikey": SUPABASE_PUBLIC_KEY,
    }


def _read_payload(handler):
    try:
        length = int(
            handler.headers.get("Content-Length", "0")
        )

        if length <= 0 or length > 12000:
            raise ValueError()

        payload = json.loads(
            handler.rfile.read(length).decode("utf-8")
        )

        if not isinstance(payload, dict):
            raise ValueError()

        return payload

    except Exception:
        raise ProfileAuthError("invalid_request")


def _authenticate_owner(handler, base):
    authorization = handler.headers.get(
        "Authorization", ""
    )

    if not authorization.startswith("Bearer "):
        raise ProfileAuthError("sign_in_required")

    user = _request(
        base + "/auth/v1/user",
        headers={
            **_public_headers(),
            "Authorization": authorization,
        },
    )

    if user.get("_http_error") or not user.get("id"):
        raise ProfileAuthError("session_invalid")

    return user


def _rest_request(base, secret, path, method="GET", payload=None):
    return _request(
        base + "/rest/v1/" + path,
        method=method,
        payload=payload,
        headers=_service_headers(secret),
    )


def _authenticate_password(base, email, password):
    return _request(
        base + "/auth/v1/token?grant_type=password",
        method="POST",
        payload={
            "email": email,
            "password": password,
        },
        headers=_public_headers(),
    )


def handle_login(handler):
    try:
        base, secret = _config()
        payload = _read_payload(handler)

        email = str(payload.get("email", "")).strip().lower()
        password = payload.get("password", "")

        if (
            not email
            or len(email) > 254
            or not re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", email)
            or not isinstance(password, str)
            or not password
            or len(password) > 256
        ):
            raise ProfileAuthError("invalid_email_or_password")

        _check_rate_limit(
            handler, "login:" + email, 5, 60
        )

        query = urlencode({
            "select": "auth_email,is_primary",
            "visible_email": "eq." + email,
            "order": "is_primary.desc,created_at.asc",
            "limit": "10",
        })

        mappings = _rest_request(
            base,
            secret,
            "account_profile_auth?" + query,
        )

        if not isinstance(mappings, list):
            raise ProfileAuthError("authentication_service_unavailable")

        # Try the original identity first, then additional profiles.
        for mapping in mappings:
            auth_email = mapping.get("auth_email")

            if not auth_email:
                continue

            session = _authenticate_password(
                base,
                auth_email,
                password,
            )

            if session.get("access_token") and session.get("refresh_token"):
                handler.send_json(200, {
                    "ok": True,
                    "session": session,
                })
                return

        raise ProfileAuthError("invalid_email_or_password")

    except ProfileAuthError as error:
        handler.send_json(400, {
            "ok": False,
            "error": str(error),
        })


def handle_create(handler):
    created_user_id = None
    base = ""
    secret = ""

    try:
        base, secret = _config()
        owner = _authenticate_owner(handler, base)
        payload = _read_payload(handler)

        username = str(payload.get("username", "")).strip().lstrip("@")
        if not re.fullmatch(r"[A-Za-z0-9_]{3,30}", username):
            raise ProfileAuthError("invalid_username")

        owner_id = str(owner["id"])
        owner_email = str(owner.get("email", "")).strip().lower()

        if not owner_email:
            raise ProfileAuthError("account_email_unavailable")

        query = urlencode({
            "select": "profile_user_id,owner_user_id,is_primary",
            "profile_user_id": "eq." + owner_id,
            "limit": "1",
        })

        owner_mapping = _rest_request(
            base, secret, "account_profile_auth?" + query
        )

        if (
            not isinstance(owner_mapping, list)
            or not owner_mapping
            or owner_mapping[0].get("owner_user_id") != owner_id
            or owner_mapping[0].get("is_primary") is not True
        ):
            raise ProfileAuthError("primary_account_required")

        _check_rate_limit(handler, "create:" + owner_id, 3, 3600)

        count_query = urlencode({
            "select": "profile_user_id",
            "owner_user_id": "eq." + owner_id,
            "limit": "10",
        })

        existing_profiles = _rest_request(
            base, secret, "account_profile_auth?" + count_query
        )

        if not isinstance(existing_profiles, list):
            raise ProfileAuthError("authentication_service_unavailable")

        if len(existing_profiles) >= 10:
            raise ProfileAuthError("profile_limit_reached")

        username_query = urlencode({
            "select": "user_id",
            "username": "eq." + username,
            "limit": "1",
        })

        matches = _rest_request(
            base, secret, "profiles?" + username_query
        )

        if not isinstance(matches, list):
            raise ProfileAuthError("authentication_service_unavailable")

        if matches:
            raise ProfileAuthError("username_taken")

        profile_id = str(uuid.uuid4())
        project_host = base.split("://", 1)[-1].split("/", 1)[0]
        internal_email = "profile-" + profile_id + "@" + project_host
        internal_password = secrets.token_urlsafe(48)

        created = _request(
            base + "/auth/v1/admin/users",
            method="POST",
            payload={
                "email": internal_email,
                "password": internal_password,
                "email_confirm": True,
                "user_metadata": {
                    "our_search_visible_email": owner_email,
                    "full_name": username,
                },
            },
            headers=_service_headers(secret),
        )

        if created.get("_http_error") or not created.get("id"):
            raise ProfileAuthError("profile_creation_failed")

        created_user_id = created["id"]

        updated = _rest_request(
            base,
            secret,
            "account_profile_auth?profile_user_id=eq." + created_user_id,
            method="PATCH",
            payload={
                "owner_user_id": owner_id,
                "visible_email": owner_email,
                "auth_email": internal_email,
                "is_primary": False,
            },
        )

        if updated.get("_http_error"):
            raise ProfileAuthError("profile_mapping_failed")

        verified = _rest_request(
            base,
            secret,
            "account_profile_auth?select=profile_user_id,owner_user_id,visible_email,auth_email,is_primary"
            "&profile_user_id=eq." + created_user_id,
        )

        if (
            not isinstance(verified, list)
            or len(verified) != 1
            or verified[0].get("owner_user_id") != owner_id
            or verified[0].get("visible_email") != owner_email
            or verified[0].get("auth_email") != internal_email
            or verified[0].get("is_primary") is not False
        ):
            raise ProfileAuthError("profile_mapping_failed")

        profile_result = _rest_request(
            base,
            secret,
            "profiles",
            method="POST",
            payload={
                "user_id": created_user_id,
                "username": username,
                "display_name": username,
            },
        )

        if isinstance(profile_result, dict) and profile_result.get("_http_error"):
            details = profile_result.get("_details", {})
            if (
                profile_result.get("_http_error") == 409
                or details.get("code") == "23505"
            ):
                raise ProfileAuthError("username_taken")
            raise ProfileAuthError("profile_creation_failed")

        profile_check = _rest_request(
            base,
            secret,
            "profiles?" + urlencode({
                "select": "user_id,username",
                "user_id": "eq." + created_user_id,
                "limit": "1",
            }),
        )

        if (
            not isinstance(profile_check, list)
            or len(profile_check) != 1
            or profile_check[0].get("username") != username
        ):
            raise ProfileAuthError("profile_creation_failed")

        session = _authenticate_password(
            base, internal_email, internal_password
        )

        if not session.get("access_token") or not session.get("refresh_token"):
            raise ProfileAuthError("profile_session_failed")

        handler.send_json(200, {
            "ok": True,
            "session": session,
        })

    except ProfileAuthError as error:
        if created_user_id and base and secret:
            _request(
                base + "/auth/v1/admin/users/" + created_user_id,
                method="DELETE",
                headers=_service_headers(secret),
            )

        handler.send_json(400, {
            "ok": False,
            "error": str(error),
        })

    except Exception:
        if created_user_id and base and secret:
            _request(
                base + "/auth/v1/admin/users/" + created_user_id,
                method="DELETE",
                headers=_service_headers(secret),
            )

        handler.send_json(500, {
            "ok": False,
            "error": "profile_creation_failed",
        })
