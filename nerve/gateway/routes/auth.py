"""Authentication routes."""

from __future__ import annotations

import asyncio
import logging
import time

from fastapi import APIRouter, Depends
from fastapi import HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from nerve.config import get_config
from nerve.gateway.auth import (
    AUTH_MODE_EXTERNAL,
    BCRYPT_COST,
    NO_IDENTITY_DETAIL,
    auth_mode,
    bcrypt_cost,
    create_session_token,
    effective_jwt_secret,
    hash_password,
    identity_store,
    is_external_mode,
    needs_rehash,
    password_length_problem,
    require_auth,
    verify_password,
)
from nerve.db.accounts import login_state_from
from nerve.gateway.routes._deps import get_deps
from nerve.gateway.routes.accounts import (
    AccountOut,
    _render,
    account_credential,
    instance_is_passwordless,
    setup_required,
)
from nerve.gateway.routes.actors import actor_out
from nerve.identity import Actor, ActorResolutionError, actor_for_account
from nerve.setup_checklist import platform_agent_name

logger = logging.getLogger(__name__)

router = APIRouter()

# Do not reveal whether a username exists.
_INVALID = "Invalid username or password"
_SETUP_REQUIRED = (
    "Setup of this instance is not complete. Complete it at /setup with the "
    "setup token that `nerve status` shows."
)

LOGIN_NONE = "none"
LOGIN_PASSWORD = "password"
LOGIN_USERNAME_PASSWORD = "username_password"
LOGIN_SETUP = "setup"

# Require both fields until authentication is ready.
_UNKNOWN_STATUS = {
    "auth_required": True,
    "login": LOGIN_USERNAME_PASSWORD,
}

# Compare unknown usernames against a fixed, unusable hash to keep login work
# independent of account existence. Its cost matches BCRYPT_COST.
_DECOY_HASH = "$2b$12$WSa90bUaYgZg94/cwtxqZuKQBrzC2BJA1MSEO/le348QlaMVKoaty"

# Pad failures to the slowest active bcrypt cost. This prevents hash cost from
# revealing whether a username exists.
_FAILURE_BUDGET_FLOOR_SECONDS = 0.05
# Limit adjustments caused by runtime jitter.
_REACTIVE_BUDGET_CEILING_SECONDS = 2.0
# Avoid making all failed logins unusable for a pathological stored cost.
_CALIBRATED_BUDGET_CEILING_SECONDS = 30.0
# Absorb normal comparison-time variation.
_FAILURE_BUDGET_HEADROOM = 1.25
_failure_budget: float | None = None
_calibrated_budget: float | None = None
# Cache the machine-dependent policy-cost measurement, not account-dependent
# costs, which may change after a configuration reload or password update.
_policy_comparison_seconds: float | None = None


def _slowest_stored_cost(accounts: list[dict], configured_password: str) -> int:
    """Highest active bcrypt cost, never below the decoy's policy cost."""
    candidates = [
        bcrypt_cost(account["credential"] or "")
        for account in accounts
        if account["credential_source"] == "local"
    ]
    candidates.append(bcrypt_cost(configured_password or ""))
    return max([cost for cost in candidates if cost is not None] + [BCRYPT_COST])


def prepare_login_timing(config, accounts: list[dict]) -> float:
    """Set the login-failure timing budget from current credential costs."""
    global _failure_budget, _calibrated_budget, _policy_comparison_seconds

    if _policy_comparison_seconds is None:
        started = time.monotonic()
        verify_password("measuring the login response budget", _DECOY_HASH)
        _policy_comparison_seconds = time.monotonic() - started

    slowest = _slowest_stored_cost(accounts, config.auth.password_hash)
    calibrated = min(
        _CALIBRATED_BUDGET_CEILING_SECONDS,
        max(
            _FAILURE_BUDGET_FLOOR_SECONDS,
            _policy_comparison_seconds * (2 ** (slowest - BCRYPT_COST))
            * _FAILURE_BUDGET_HEADROOM,
        ),
    )
    if slowest != BCRYPT_COST and calibrated != _calibrated_budget:
        logger.info(
            "Login failure budget is %.2fs: a credential in use is at bcrypt "
            "cost %d rather than %d. It drops back once that account's owner "
            "next signs in, which re-hashes it at the current cost.",
            calibrated, slowest, BCRYPT_COST,
        )
    _calibrated_budget = calibrated
    _failure_budget = calibrated
    return _failure_budget


def _reactive_ceiling() -> float:
    base = _calibrated_budget or _REACTIVE_BUDGET_CEILING_SECONDS
    return max(_REACTIVE_BUDGET_CEILING_SECONDS, base * 2)


def _observe_comparison(seconds: float) -> None:
    """Boundedly raise the budget when reality exceeds calibration."""
    global _failure_budget
    if _failure_budget is not None and seconds > _failure_budget:
        _failure_budget = min(
            _reactive_ceiling(),
            max(_FAILURE_BUDGET_FLOOR_SECONDS, seconds * _FAILURE_BUDGET_HEADROOM),
        )


def _timed_verify(plain: str, hashed: str) -> bool:
    """``verify_password``, with the comparison's cost fed to the budget."""
    started = time.monotonic()
    try:
        return verify_password(plain, hashed)
    finally:
        _observe_comparison(time.monotonic() - started)


async def _refuse(started_at: float, detail: str) -> HTTPException:
    """Wait out the timing budget and return a login error."""
    remaining = (_failure_budget or 0.0) - (time.monotonic() - started_at)
    if remaining > 0:
        await asyncio.sleep(remaining)
    return HTTPException(status_code=401, detail=detail)


async def _maybe_upgrade_hash(store, account: dict, password: str) -> None:
    """Replace a verified local hash at an outdated cost."""
    if account["credential_source"] != "local":
        return
    stored = account["credential"] or ""
    if not needs_rehash(stored):
        return
    if password_length_problem(password):
        return
    try:
        swapped = await store.replace_credential_if_unchanged(
            account["id"], expected=stored, credential=hash_password(password),
        )
    except Exception as e:  # noqa: BLE001 - a failed upgrade must not fail the login
        logger.warning(
            "Could not re-hash account %s at the current cost: %s", account["id"], e,
        )
        return
    if swapped:
        logger.info(
            "Re-hashed account %s at the current bcrypt cost after a successful "
            "login (its stored hash carried an older work factor)", account["id"],
        )
    else:
        logger.info(
            "Skipped re-hashing account %s: its credential changed while this "
            "login was in flight, so the newer one stands", account["id"],
        )


class LoginRequest(BaseModel):
    password: str
    username: str | None = None


class LoginResponse(BaseModel):
    token: str


async def _local_login_only() -> None:
    """Answer 404 in external mode, where the gateway signs people in.

    FastAPI runs this dependency before it validates the login fields, so a
    JSON body with missing or wrong fields also gets 404. A body that is not
    valid JSON gets 422.
    """
    if is_external_mode():
        raise HTTPException(status_code=404, detail="Not Found")


@router.post(
    "/api/auth/login",
    response_model=LoginResponse,
    dependencies=[Depends(_local_login_only)],
)
async def login(req: LoginRequest):
    """Authenticate a local account and return a session token."""
    config = get_config()
    secret = effective_jwt_secret(config)
    if not secret:
        # Startup normally generates or loads the signing secret.
        raise HTTPException(
            status_code=503,
            detail="No session signing secret is available yet; restart the "
            "gateway so one is generated, or set auth.jwt_secret.",
        )

    store = identity_store()
    if store is None:
        raise HTTPException(status_code=503, detail=NO_IDENTITY_DETAIL)

    # Calibrate before starting the request timer so the first login is not
    # distinguishable from later attempts.
    accounts = await store.list_accounts()
    prepare_login_timing(config, accounts)
    started_at = time.monotonic()

    state = login_state_from(accounts, setup_complete=await store.setup_completed())
    if setup_required(state, config):
        # `/api/auth/status` already says so, so this reveals nothing new.
        raise HTTPException(status_code=409, detail=_SETUP_REQUIRED)
    passwordless = instance_is_passwordless(state, config)
    username = (req.username or "").strip()

    if username:
        account = await store.get_account_by_username(username)
    elif state.single_account:
        account = accounts[0]
    else:
        account = None

    if account is None:
        _timed_verify(req.password, _DECOY_HASH)
        raise await _refuse(started_at, _INVALID)

    credential = account_credential(account, config)
    if credential:
        if not _timed_verify(req.password, credential):
            raise await _refuse(started_at, _INVALID)
    elif not passwordless:
        # Multi-account restores without secrets have no usable credential.
        _timed_verify(req.password, _DECOY_HASH)
        raise await _refuse(started_at, _INVALID)
    # A sole passwordless account accepts any password.

    try:
        actor: Actor = await actor_for_account(store, account["id"])
    except ActorResolutionError as e:
        # Reveal account state only after the credential is verified.
        raise await _refuse(started_at, str(e)) from e

    if credential:
        await _maybe_upgrade_hash(store, account, req.password)

    return LoginResponse(token=create_session_token(secret, actor.account_id))


@router.get("/api/auth/status")
async def auth_status():
    """Describe the login form without identifying accounts.

    ``mode`` is the authentication mode. ``auth_required`` is the legacy
    spelling of ``login != 'none'``. Missing startup state fails closed to
    username and password. ``setup`` means that only the setup-token claim is
    permitted.

    In external mode, the gateway signs people in. The response does not read
    local login state, and ``login`` keeps the fail-closed value.
    """
    mode = auth_mode()
    if mode == AUTH_MODE_EXTERNAL:
        return {"mode": mode, **_UNKNOWN_STATUS}

    config = get_config()
    store = identity_store()
    if store is None or not effective_jwt_secret(config):
        return {"mode": mode, **_UNKNOWN_STATUS}

    state = await store.login_state()
    if setup_required(state, config):
        login_kind = LOGIN_SETUP
    elif instance_is_passwordless(state, config):
        login_kind = LOGIN_NONE
    elif state.single_account:
        login_kind = LOGIN_PASSWORD
    else:
        login_kind = LOGIN_USERNAME_PASSWORD

    return {
        "mode": mode,
        "auth_required": login_kind != LOGIN_NONE,
        "login": login_kind,
    }


@router.get("/api/auth/check", dependencies=[Depends(require_auth)])
async def check_auth():
    return {"authenticated": True}


class ViewerActor(BaseModel):
    """One actor, in the shape ``GET /api/actors`` returns."""

    id: str
    kind: str
    display_name: str | None
    username: str | None = None


class ViewerPreview(BaseModel):
    """The Preview tab is on (``artifacts.preview``): the most bytes that
    the files of one preview may have together."""

    max_bytes: int


class ViewerArtifacts(BaseModel):
    """External mode only: whether the Preview tab has the Publish button
    (``artifacts.publish``), and the origin of the artifact viewer whose
    addresses the chat shows in a frame (``artifacts.viewer_origin``)."""

    publish: bool
    viewer_origin: str | None


class ViewerResponse(BaseModel):
    actor: ViewerActor
    account: AccountOut | None
    # Only while the gateway serves previews; absent otherwise.
    preview: ViewerPreview | None = None
    # Only in external mode with artifacts.publish or artifacts.viewer_origin.
    artifacts: ViewerArtifacts | None = None
    # Only when NERVE_DISPLAY_NAME names the agent; absent otherwise.
    agent_name: str | None = None
    # Only while ``ui.experimental`` is on, and then true; absent otherwise.
    experimental_ui: bool | None = None


@router.get("/api/auth/me", response_model=ViewerResponse)
async def who_am_i(actor: Actor = Depends(require_auth)):
    """The actor this request acts as, and its local account if it has one.

    The web UI compares message and session authors with ``actor``.
    ``account`` is ``None`` for a credential without an account, such as the
    system principal's. ``preview`` is there only while the gateway serves
    the Preview tab (``nerve/gateway/routes/preview.py``). ``artifacts`` is
    there only in external mode with ``artifacts.publish`` or
    ``artifacts.viewer_origin`` set (``nerve/gateway/routes/artifacts.py``).
    ``agent_name`` is there only when ``NERVE_DISPLAY_NAME`` names the agent
    (:func:`nerve.setup_checklist.platform_agent_name`); the web UI puts it in
    the browser tab title. ``experimental_ui`` is there only while
    ``ui.experimental`` is on.
    """
    db = get_deps().db
    ref = await db.get_actor_ref(actor.actor_id)
    if ref is None:  # pragma: no cover - require_auth resolved it a moment ago
        raise HTTPException(status_code=401, detail="This credential names no actor")
    account = await db.get_account(actor.account_id) if actor.account_id else None
    body = ViewerResponse(
        actor=ViewerActor(**actor_out(ref)),
        account=await _render(db, account) if account else None,
    ).model_dump(mode="json", by_alias=True)
    body.pop("preview")
    body.pop("artifacts")
    body.pop("agent_name")
    body.pop("experimental_ui")
    if get_config().ui.experimental:
        body["experimental_ui"] = True
    agent_name = platform_agent_name()
    if agent_name is not None:
        body["agent_name"] = agent_name
    if get_deps().preview_serving:
        from nerve.gateway.routes.preview import PREVIEW_MAX_BYTES

        body["preview"] = ViewerPreview(max_bytes=PREVIEW_MAX_BYTES).model_dump()
    from nerve.artifacts.publish import publish_settings

    # The settings pinned at start; external mode only. As it is without
    # them: no ``artifacts`` member.
    artifacts = publish_settings(get_config())
    if artifacts.publish or artifacts.viewer_origin:
        body["artifacts"] = ViewerArtifacts(
            publish=artifacts.publish, viewer_origin=artifacts.viewer_origin or None,
        ).model_dump()
    # As it is, so that the answer has no ``preview`` member while it is off.
    return JSONResponse(body)
