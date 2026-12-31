"""Shared test fixtures for Nerve tests."""

import asyncio
import atexit
import json
import os
import shutil
import sqlite3
import sys
import tempfile
import uuid
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from typing import get_args

import bcrypt
import pytest
import pytest_asyncio
from fastapi import WebSocket
from fastapi.routing import APIRoute
from pydantic import TypeAdapter, ValidationError

# The suite takes nothing from the shell that changes what Nerve does, and it
# writes nothing into the home directory of the person who runs it. This runs
# before nerve is imported, because a module can read both at import. A hosted
# agent's VM sets about twenty NERVE_* variables and an egress proxy in every
# shell: with them, setup tests act as on a hosted agent and requests to local
# fakes go to the proxy, and some tests wait forever. A GitHub token gives a
# credential that no test set. Tests start the Claude Code and GitHub command
# lines, which write into HOME. A test about one of these variables sets it.
# The inputs of the live tests (docs/testing-slack.md) stay.
_AMBIENT_VARIABLES = frozenset({
    "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY",
    "http_proxy", "https_proxy", "all_proxy", "no_proxy",
    "GH_TOKEN", "GITHUB_TOKEN",
})
_LIVE_TEST_INPUTS = ("NERVE_SLACK_TEST_",)


def _ambient(name: str) -> bool:
    if name.startswith("NERVE_"):
        return not name.startswith(_LIVE_TEST_INPUTS)
    return name in _AMBIENT_VARIABLES


for _name in [name for name in os.environ if _ambient(name)]:
    del os.environ[_name]
_SUITE_HOME = tempfile.mkdtemp(prefix="nerve-test-home-")
os.environ["HOME"] = _SUITE_HOME
atexit.register(shutil.rmtree, _SUITE_HOME, ignore_errors=True)

import nerve.config  # imported so its constants can be re-pointed
from nerve import paths
from nerve.agent.streaming import broadcaster
from nerve.db import Database
from nerve.db import base as db_base
from nerve.db.accounts import SYSTEM_ACTOR_ID_TRIGGER, SYSTEM_ACTOR_ID_TRIGGER_SQL
from nerve.gateway.live_events import LiveEvent
from nerve.gateway.routes.session_answers import Block
from nerve.identity import Actor
from scripts.write_openapi import answer_models

# Machine-local paths that are already materialized by the time a fixture runs,
# keyed by attribute name -> location under the state dir.
#
# ``nerve.paths`` re-reads NERVE_HOME on every call, but a module-level
# ``X = paths.nerve_path(...)`` is evaluated when its module is imported, and
# pytest imports every test module (and everything it pulls in) before the first
# fixture executes. The env override below therefore lands too late for such a
# constant — and by then ``from nerve.config import X`` has copied the stale
# Path into each importer's namespace, so patching the definition alone misses
# them.
#
# Left alone they name the developer's live install: `nerve restart --resume`
# appends to the real resume queue and the daemon-side drainer *unlinks* it. One
# test that forgets one patch is enough to destroy state on the machine running
# the suite, which is why isolation happens here instead of per test.
_IMPORT_TIME_STATE_PATHS = {"RESUME_QUEUE_FILE": ("resume-after-restart",)}


def _repoint_import_time_state_paths(monkeypatch: pytest.MonkeyPatch) -> None:
    """Rewrite every in-memory copy of the constants above to the temp state dir.

    Sweeps the already-imported ``nerve`` modules rather than listing the known
    importers, so a new consumer is covered the day it is added instead of the
    day someone notices. A module imported later, inside a test body, picks up
    the patched definition in ``nerve.config`` — which is why this file imports
    it eagerly.
    """
    for attr, parts in _IMPORT_TIME_STATE_PATHS.items():
        target = paths.nerve_path(*parts)
        for name, module in list(sys.modules.items()):
            if module is None or not (name == "nerve" or name.startswith("nerve.")):
                continue
            # Type check keeps an unrelated same-named attribute from being
            # replaced with a Path behind its owner's back.
            if isinstance(getattr(module, attr, None), Path):
                monkeypatch.setattr(module, attr, target)


_HANDLE_REQUEST = APIRoute.handle


async def _handle_and_check(self, scope, receive, send):
    """Answer a request, then compare the answer with the model of the route.

    Clients make their types from docs/openapi.json, so an answer must have
    exactly the fields and types of its model. FastAPI does not check a model
    in ``responses``.
    """
    models = answer_models(self)
    sent = []

    async def keep(message):
        if models:
            sent.append(message)
        await send(message)

    await _HANDLE_REQUEST(self, scope, receive, keep)
    model = models.get(sent[0]["status"]) if sent else None
    if model:
        body = b"".join(message.get("body", b"") for message in sent)
        try:
            model.model_validate_json(body, strict=True, extra="forbid")
        except ValidationError as error:
            raise AssertionError(
                f"{scope['method']} {self.path} answered {sent[0]['status']} "
                f"and the body does not fit the model: {error}"
            ) from None


APIRoute.handle = _handle_and_check
_CLOSE_DATABASE = Database.close
_STORED_BLOCKS = TypeAdapter(list[Block])


async def _close_and_check_blocks(self):
    """Compare the blocks in the closed database file with their models.

    Many tests store a message, and few read it through the route. The file is
    read after the close, so the close is the same as without the check.
    """
    await _CLOSE_DATABASE(self)
    if str(self.db_path) == ":memory:" or not self.db_path.is_file():
        return
    path = self.db_path.resolve()
    uri = f"{path.as_uri()}?mode=ro"
    # Another open connection keeps the last writes in the -wal file, which
    # ``immutable`` does not read. Without that file, only ``immutable`` makes
    # no new one.
    if not Path(f"{path}-wal").exists():
        uri += "&immutable=1"
    with closing(sqlite3.connect(uri, uri=True)) as connection:
        rows = connection.execute(
            "SELECT blocks FROM messages WHERE blocks IS NOT NULL",
        ).fetchall()
    for (blocks,) in rows:
        try:
            _STORED_BLOCKS.validate_json(blocks, strict=True, extra="forbid")
        except ValidationError as error:
            raise AssertionError(
                f"The blocks of a stored message do not fit their models: {error}"
            ) from None


Database.close = _close_and_check_blocks


_EVENT_MODELS = {
    get_args(model.model_fields["type"].annotation)[0]: model
    for model in get_args(get_args(LiveEvent)[0])
}
_WRONG_EVENTS: list[str] = []
_BROADCAST = broadcaster.broadcast
_SEND_JSON = WebSocket.send_json


def check_event(event):
    """Compare a WebSocket event with its model, as an answer above.

    The code that sends an event often catches an error of it, so a wrong
    event is kept and fails its test at the end. A test whose own broadcaster
    or socket takes the events of Nerve can call this too.
    """
    model = _EVENT_MODELS.get(event.get("type"))
    if model:
        try:
            model.model_validate_json(json.dumps(event), strict=True, extra="forbid")
        except (TypeError, ValueError) as error:  # of json.dumps too
            _WRONG_EVENTS.append(f"The event {event['type']} does not fit its model: {error}")


async def _broadcast_and_check(session_id, message, *args, **kwargs):
    check_event(message)
    await _BROADCAST(session_id, message, *args, **kwargs)


async def _send_json_and_check(self, data, *args, **kwargs):
    check_event(data)
    await _SEND_JSON(self, data, *args, **kwargs)


# Nerve sends through this one broadcaster. A test that makes up events uses a
# StreamBroadcaster of its own, which is not checked.
broadcaster.broadcast = _broadcast_and_check
WebSocket.send_json = _send_json_and_check


@pytest.fixture(autouse=True)
def wrong_events():
    """The errors of check_event in this test. One that stays fails the test."""
    _WRONG_EVENTS.clear()
    yield _WRONG_EVENTS
    assert not _WRONG_EVENTS, "\n".join(_WRONG_EVENTS)


@pytest.fixture(scope="session")
def event_loop():
    """Use a single event loop for all tests."""
    loop = asyncio.new_event_loop()
    yield loop
    loop.close()


@pytest.fixture(autouse=True)
def _isolate_nerve_state_files(tmp_path, monkeypatch):
    """Keep tests away from the real ~/.nerve state files.

    The config-dir pointer, wizard init-state, Telegram pairing file, DB,
    caches, etc. all live under ~/.nerve on a real install. Tests must never
    read or mutate them (running the suite on a live box would otherwise
    repoint the daemon's config discovery or leak pairing codes).

    Every machine-local path now funnels through ``nerve.paths.nerve_home()``,
    which honors the ``NERVE_HOME`` env var, so a single override isolates the
    whole state directory instead of patching each constant individually — with
    the exception of the paths already frozen at import time, which the second
    step rewrites by hand.
    """
    state_dir = tmp_path / "_nerve_state"
    monkeypatch.setenv("NERVE_HOME", str(state_dir))
    _repoint_import_time_state_paths(monkeypatch)


@pytest.fixture(autouse=True)
def _no_ambient_platform_activity_socket(monkeypatch):
    """Keep the gateway's activity reporter off the machine's real socket.

    On a machine that runs on a platform with a local activity socket, the
    default ``platform.activity_socket`` exists, and every test that starts
    the gateway lifespan would report its fake turns and connections there.
    The default is resolved when a config is built, so pointing it at nothing
    here covers every config a test builds. Tests about the reporter name
    their own socket.
    """
    monkeypatch.setattr(nerve.config, "DEFAULT_PLATFORM_ACTIVITY_SOCKET", "")


@pytest.fixture(autouse=True)
def _no_ambient_provider_credential(monkeypatch):
    """Strip the developer shell's model credentials from every test.

    ``NerveConfig.credential_available()`` and ``resolve_anthropic_api_key()``
    read ``ANTHROPIC_API_KEY`` / ``CLAUDE_CODE_OAUTH_TOKEN`` so that an
    environment-provisioned instance works. A test that means "no credential"
    must therefore not inherit one from whoever runs the suite; tests about
    the environment set the variables themselves.
    """
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    monkeypatch.delenv("CLAUDE_CODE_OAUTH_TOKEN", raising=False)


#: What the stand-in GitHub CLI probe below answers: no ``gh`` on the machine.
NO_GITHUB_CLI = {"cli": False, "authenticated": False, "login": None, "hint": None}


@pytest.fixture(autouse=True)
def _no_real_github_cli(monkeypatch):
    """Never run the developer's GitHub CLI for the onboarding's facts.

    Every onboarding start gathers facts about the instance, ``gh auth
    status`` included (:mod:`nerve.onboarding_environment`). A test that opens
    the conversation (directly, or through Finish) must neither wait for nor
    depend on whoever is signed in on the machine running the suite: the probe
    answers "not installed" unless a test replaces it.
    """
    from nerve import onboarding_environment

    monkeypatch.setattr(onboarding_environment, "_github_cli", lambda timeout: dict(NO_GITHUB_CLI))


@pytest.fixture(autouse=True)
def _reset_setup_process_state(monkeypatch):
    """The setup modules keep per-process memory (detection caches, the last
    provider test, the restart flag, the startup-config snapshot). None of it
    may leak from one test into the next, whichever file the tests live in.
    """
    from nerve import config_reload, setup_checks

    setup_checks.reset_caches()
    monkeypatch.setattr(config_reload, "_startup_config", None)
    catalog = sys.modules.get("nerve.models_catalog")
    if catalog is not None:
        catalog.reset_cache()  # the fingerprint-keyed catalog and any warm-up
    routes = sys.modules.get("nerve.gateway.routes.setup")
    if routes is not None:
        routes._bot_usernames.clear()
        monkeypatch.setattr(routes, "_restart_requested", False)
        monkeypatch.setattr(routes, "_last_provider_test", None)
        # One pending Telegram sign-in per process: never one left by another test.
        from nerve import setup_telegram_login

        monkeypatch.setattr(routes, "_telegram_login", setup_telegram_login.TelegramLogin())
    yield
    setup_checks.reset_caches()
    if catalog is not None:
        catalog.reset_cache()
    routes = sys.modules.get("nerve.gateway.routes.setup")
    if routes is not None:
        routes._bot_usernames.clear()


@pytest.fixture(autouse=True)
def _unpin_jwt_secret():
    """Clear the process signing secret before and after each test.

    Startup pins the secret once per process. A test that pins one must not
    leave it in force for the next test.
    """
    from nerve.gateway.auth import unpin_jwt_secret

    unpin_jwt_secret()
    yield
    unpin_jwt_secret()


@pytest.fixture(autouse=True)
def _unpin_auth_mode(monkeypatch):
    """Clear the authentication mode before and after each test.

    ``create_app()`` pins the mode once per process, and before a pin the mode
    comes from ``NERVE_AUTH_MODE``. Each test starts in local mode, whatever
    the shell sets, and a test that pins a mode does not leave it in force.
    The publish settings of artifacts, which ``create_app()`` pins too, are
    cleared the same way.
    """
    from nerve.artifacts.publish import unpin_publish_settings
    from nerve.gateway.auth import AUTH_MODE_ENV, unpin_auth_mode

    monkeypatch.delenv(AUTH_MODE_ENV, raising=False)
    unpin_auth_mode()
    unpin_publish_settings()
    yield
    unpin_auth_mode()
    unpin_publish_settings()


@pytest.fixture(scope="session", autouse=True)
def _deterministic_umask():
    """Run the suite under umask 022, whatever the developer's shell has.

    ``Database.connect`` refuses a group-writable state directory, and under
    umask 002 every plain ``mkdir()`` in a fixture makes one. Tests about the
    umask set their own.
    """
    old = os.umask(0o022)
    yield
    os.umask(old)


# The actor a test that is not about authentication runs as. Its synthetic ids
# are UUID-shaped like production ids and are not rows in ``actor_refs``
# — these fixtures do not store actor ids, so no foreign key checks them. Tests
# that persist an actor id must create the corresponding ``actor_refs`` row.
TEST_ACTOR = Actor(
    actor_id="00000000-0000-4000-8000-00000000ac70",
    kind="human",
    account_id="00000000-0000-4000-8000-00000000acc7",
    display_name="Test Account",
)


@pytest.fixture
def bypass_auth():
    """Replace ``require_auth`` on a test app.

    Without a signing secret every auth check fails closed, so route tests
    that are not about auth use this. Yields a function that takes the app
    and returns it. Auth tests use the real dependency.

    The override returns a real :class:`~nerve.identity.Actor`, not a stub
    dict: a route that starts reading the actor must see the same type in tests
    that it sees in production.
    """
    from nerve.gateway.auth import require_auth

    apps = []

    def _bypass(app):
        app.dependency_overrides[require_auth] = lambda: TEST_ACTOR
        apps.append(app)
        return app

    yield _bypass
    for app in apps:
        app.dependency_overrides.pop(require_auth, None)


@dataclass(frozen=True)
class _TestIdentity:
    owner_account_id: str
    owner_actor_id: str
    system_actor_id: str


@pytest.fixture
def open_identity_db():
    """Factory: a connected ``Database`` with one test account.

    Returns ``(db, identity)`` with the account, human actor, and the
    migration-created system actor ids. This intentionally uses the narrow
    internal bootstrap primitive: tests create exceptional account states
    directly instead of expanding the production Database API for fixtures.
    Await it **in the event loop that will use the database**: a sync
    ``TestClient`` test should call it through ``client.portal`` so the
    connection's write lock belongs to the loop the app runs in.

    The caller closes the database.
    """

    async def _open(db_path, *, credential_source: str = "none", display_name=None):
        database = Database(Path(db_path))
        await database.connect()
        account = await database._bootstrap_first_account(
            credential_source=credential_source, display_name=display_name,
        )
        assert account.created and account.account_id and account.actor_id
        identity = _TestIdentity(
            owner_account_id=account.account_id,
            owner_actor_id=account.actor_id,
            system_actor_id=database.system_actor_id,
        )
        return database, identity

    return _open


@pytest.fixture
def wire_identity_store(monkeypatch):
    """Point the request path's actor resolution at a database.

    ``require_auth`` resolves the actor against ``get_deps().db``, which the
    gateway lifespan wires before it serves. A test that builds its own app
    wires it here instead; ``monkeypatch`` puts the previous container back
    afterwards, so one test's (closed) database can never be resolved against
    by the next.
    """
    from nerve.gateway.routes import _deps as deps_module

    def _wire(database):
        monkeypatch.setattr(
            deps_module, "_deps", deps_module.RouteDeps(engine=None, db=database),
        )
        return database

    return _wire


@pytest.fixture
def clean_registry():
    """Snapshot ``GATE_REGISTRY`` and restore it after the test.

    The gate-plugin loader mutates the process-global registry; without this,
    gates registered by one test would leak into the others (and into
    test_cron_gates.py, which asserts on the exact built-in set).
    """
    from nerve.cron.gates import GATE_REGISTRY

    saved = dict(GATE_REGISTRY)
    try:
        yield
    finally:
        GATE_REGISTRY.clear()
        GATE_REGISTRY.update(saved)


@pytest_asyncio.fixture
async def db(tmp_path):
    """Create a fresh in-memory-like database for each test."""
    db_path = tmp_path / "test.db"
    database = Database(db_path)
    await database.connect()
    yield database
    await database.close()


def pytest_configure(config):
    config.addinivalue_line(
        "markers",
        "real_migrations: open each new database by running every migration, "
        "not by copying the migrated template",
    )
    config.addinivalue_line(
        "markers", "real_bcrypt_cost: hash passwords at the production bcrypt cost",
    )


# Database.connect as Nerve defines it, before the fixture below wraps it.
_CONNECT_WITH_MIGRATIONS = db_base.Database.connect


@pytest.fixture(scope="session")
def _migrated_template(tmp_path_factory):
    """A database file that has all migrations, made once for each process.

    Running all migrations on a new file takes about 80 ms, and the suite opens
    some thousands of new databases.
    """
    path = tmp_path_factory.mktemp("migrated-template") / "nerve.db"

    async def _build():
        database = Database(path)
        await _CONNECT_WITH_MIGRATIONS(database)
        await database.close()

    asyncio.run(_build())
    return path


def _copy_template(template: Path, target: Path) -> None:
    """Copy the template to ``target`` and give it its own system actor ID.

    Migration v047 gives each new database a random system actor ID, and in a
    new database only ``actor_refs`` holds it. A trigger refuses the change, so
    it is dropped and made again in the same transaction, as
    ``AccountStore._rekey_system_actor`` does.
    """
    target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    shutil.copyfile(template, target)
    os.chmod(target, 0o600)
    with closing(sqlite3.connect(target, isolation_level=None)) as connection:
        connection.execute("BEGIN IMMEDIATE")
        connection.execute(f"DROP TRIGGER {SYSTEM_ACTOR_ID_TRIGGER}")
        connection.execute(
            "UPDATE actor_refs SET id = ? WHERE kind = 'system'", (str(uuid.uuid4()),),
        )
        connection.execute(SYSTEM_ACTOR_ID_TRIGGER_SQL)
        connection.execute("COMMIT")


@pytest.fixture(autouse=True)
def _new_databases_from_template(_migrated_template, monkeypatch, request):
    """Open a database file that does not exist yet from the migrated template.

    A file that exists is opened as usual, so a test that makes an old schema
    gets its migrations. A test that must run all migrations on a new file
    uses the ``real_migrations`` marker.
    """
    if request.node.get_closest_marker("real_migrations"):
        return

    async def connect(self):
        if not self.db_path.exists():
            _copy_template(_migrated_template, self.db_path)
        await _CONNECT_WITH_MIGRATIONS(self)

    monkeypatch.setattr(db_base.Database, "connect", connect)


# A bcrypt hash at the production cost takes about 0.25 s. Tests that are not
# about the cost hash at the lowest cost that bcrypt accepts.
_TEST_BCRYPT_COST = 4
_TEST_DECOY_HASH = bcrypt.hashpw(b"decoy", bcrypt.gensalt(rounds=_TEST_BCRYPT_COST)).decode()
_GENSALT = bcrypt.gensalt


@pytest.fixture(autouse=True)
def _cheap_bcrypt_cost(monkeypatch, request):
    """Set the policy bcrypt cost to 4, with a decoy hash at the same cost.

    The login failure budget compares the stored costs with the policy cost
    and measures the decoy, so the three values change together, and no
    budget measured at another cost stays in force.
    ``bcrypt.gensalt()`` without ``rounds`` gives the cost too. Tests about the
    cost use the ``real_bcrypt_cost`` marker.
    """
    if request.node.get_closest_marker("real_bcrypt_cost"):
        return
    from nerve.gateway import auth as auth_module
    from nerve.gateway.routes import auth as auth_routes

    monkeypatch.setattr(auth_module, "BCRYPT_COST", _TEST_BCRYPT_COST)
    monkeypatch.setattr(auth_routes, "BCRYPT_COST", _TEST_BCRYPT_COST)
    monkeypatch.setattr(auth_routes, "_DECOY_HASH", _TEST_DECOY_HASH)
    for measured in ("_policy_comparison_seconds", "_calibrated_budget", "_failure_budget"):
        monkeypatch.setattr(auth_routes, measured, None)
    monkeypatch.setattr(
        bcrypt, "gensalt",
        lambda rounds=_TEST_BCRYPT_COST, prefix=b"2b": _GENSALT(rounds=rounds, prefix=prefix),
    )
