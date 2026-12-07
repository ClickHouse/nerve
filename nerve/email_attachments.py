"""Attach a workspace file to an email that the agent sends.

In external mode the platform gives the agent its email tools through the
server ``email`` of the MCP gateway's catalog: ``send`` sends a message to
people of the agent. The MCP calls carry only the metadata of a file; its
bytes go to the object store of the platform first, as the files of an
artifact do (:mod:`nerve.artifacts.publish`):

1. The model calls ``attach_email_file(path)``. The runtime describes the
   file by the path rules of a bundle (below the workspace, no ``..``, no
   symbolic link, no hidden name, a regular file;
   :func:`~nerve.artifacts.bundle.describe_workspace_file`), checks its
   size and its name (the rules of the mail service, :func:`valid_name`),
   and reads it once for its SHA-256.
2. The runtime calls ``begin_attachment`` of the server ``email`` with the
   name, the media type, the size and the SHA-256. The platform checks its
   rules, keeps a pending attachment of the agent, and answers with its ID
   and an upload link: a short-lived right to write one object, a ``PUT``
   with exactly the headers of the answer (the size, the checksum and "no
   second write" are signed).
3. The runtime sends the file to the link and gives the attachment ID to
   the model, which names it in ``attachments`` of ``send``.

The model never sees ``begin_attachment`` (``RUNTIME_ONLY_TOOLS``; the
backends keep it out of its tool list). The upload link goes to the
``PUT`` and nowhere else: not into a result, an error text, a log line or
an exception that leaves this module. Before any byte goes to it, its
origin must be one of ``email.upload_origins``, and the link must have
exactly the three headers of the tool contract. The ``PUT`` carries these
headers and ``Host`` only, follows no redirect, goes out through the
general egress relay (the ``https`` proxy of the environment, also for a
host that ``NO_PROXY`` names; :func:`upload_client`), and reads no byte of
the answer. While the runtime calls ``begin_attachment`` and while it
uploads, the records of the HTTP loggers are emptied
(:func:`~nerve.artifacts.publish.uploading`).

No tool result and no error text names the file or its path: each error is
a fixed sentence. The HTTP endpoint records no argument and no result of
the tool, and names no argument value in its schema errors
(``ToolSpec.audit_payload``).

The file is read for the hash and again for the upload, and the opened file
must be the described file. Bytes that differ from the hashed ones when they
are sent are refused by the store: the link signs their checksum.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import re
import unicodedata
import urllib.request
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from typing import Any, BinaryIO

import httpx

from nerve.artifacts.bundle import (
    DEFAULT_MEDIA_TYPE,
    MEDIA_TYPES,
    BundleError,
    BundleRefusal,
    WorkspaceFile,
    describe_workspace_file,
    open_workspace_file,
)
from nerve.artifacts.publish import (
    CHUNK_BYTES,
    INVALID_ARGUMENTS,
    MAX_LINK_URL_CHARS,
    PLATFORM_ERROR,
    PLATFORM_UNAVAILABLE,
    SERVER_MISSING,
    SERVER_REFUSED,
    UPLOAD_CONNECT_TIMEOUT_SECONDS,
    UPLOAD_FAILED,
    UPLOAD_ORIGIN_REFUSED,
    UPLOAD_ORIGINS_MISSING,
    UPLOAD_TIMEOUT_SECONDS,
    ToolCaller,
    allowed_upload_origins,
    checksum_header,
    uploading,
)
from nerve.config import is_loopback_host, upload_origin

logger = logging.getLogger(__name__)

# --- The email server of the platform --------------------------------------

#: The catalog server of the MCP gateway that has the email tools.
EMAIL_SERVER_ID = "email"
TOOL_BEGIN_ATTACHMENT = "begin_attachment"
#: The tools of the email server that only the runtime calls. The backends
#: keep them out of the tool list of the model, by server and tool name.
RUNTIME_ONLY_TOOLS: dict[str, frozenset[str]] = {
    EMAIL_SERVER_ID: frozenset({TOOL_BEGIN_ATTACHMENT}),
}
#: The tool of the model that sends the email, as the model names it.
SEND_TOOL = f"mcp__{EMAIL_SERVER_ID}__send"

#: The runtime tool of the model.
ATTACH_TOOL = "attach_email_file"

#: The limits of the mail service, in decimal units. One file has at most
#: 20 MB. A sent message has at most 40 MB after base64, which leaves about
#: 29 MB of files in one message.
MB = 1_000_000
MAX_ATTACHMENT_BYTES = 20 * MB
MESSAGE_FILES_MB = 29
TOTAL_LIMIT_SENTENCE = (
    f"One email can carry about {MESSAGE_FILES_MB} MB of files in total, so two files of "
    f"{MAX_ATTACHMENT_BYTES // MB} MB do not fit in one email."
)

#: The time of one call of ``begin_attachment`` through the MCP gateway,
#: from the request to the end of the answer.
CALL_TIMEOUT_SECONDS = 60.0

#: The media type of a file, from the extension of its name: the types of a
#: bundle, and the types of documents and archives that mail often carries.
#: Every other file is ``DEFAULT_MEDIA_TYPE``. The type is never read from
#: the content.
MAIL_MEDIA_TYPES: dict[str, str] = {
    **MEDIA_TYPES,
    ".doc": "application/msword",
    ".docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    ".xls": "application/vnd.ms-excel",
    ".xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    ".ppt": "application/vnd.ms-powerpoint",
    ".pptx": "application/vnd.openxmlformats-officedocument.presentationml.presentation",
    ".odt": "application/vnd.oasis.opendocument.text",
    ".ods": "application/vnd.oasis.opendocument.spreadsheet",
    ".odp": "application/vnd.oasis.opendocument.presentation",
    ".rtf": "application/rtf",
    ".tsv": "text/tab-separated-values",
    ".ics": "text/calendar",
    ".eml": "message/rfc822",
    ".zip": "application/zip",
    ".gz": "application/gzip",
    ".tar": "application/x-tar",
    ".heic": "image/heic",
}

# --- Errors ----------------------------------------------------------------

#: The refusal reasons of ``begin_attachment``. ``attachments_off`` is also
#: the error of an email server that does not have the tool.
ATTACHMENTS_OFF = "attachments_off"
ATTACHMENTS_OFF_SENTENCE = "Files cannot be attached to the email of this agent now. Send the email without files."
REFUSAL_SENTENCES: dict[str, str] = {
    ATTACHMENTS_OFF: ATTACHMENTS_OFF_SENTENCE,
    "attachment_too_large": (
        f"The file is larger than one file of an email can be ({MAX_ATTACHMENT_BYTES // MB} MB)."
    ),
    "attachment_type_blocked": (
        "The mail service does not send files of this type, such as .exe or .bat files."
    ),
    "sending_off": (
        "Email is off for this agent. A member can turn on Send email in the Email panel of the "
        "agent page in the console."
    ),
    "agent_archived": "The agent is archived and cannot send email.",
    "attachment_name_invalid": (
        "The file name cannot be the name of a file of an email: it needs an extension after its "
        "last dot (such as .txt or .pdf), at most 255 bytes, and no control characters. Copy the "
        "file to a workspace path with such a name, for example report.txt, and attach the copy."
    ),
    "attachment_media_type_invalid": (
        "The platform did not take the media type of the file. Update Nerve or the platform."
    ),
    "attachment_pending_limit": (
        "This agent has too many attached files that no email has sent yet. Send the emails of "
        "those files first, or try again later: a file that is not sent expires."
    ),
    "invalid_arguments": (
        "The platform did not take the arguments of the attachment. Update Nerve or the platform."
    ),
}
#: The fixed text of a failure of the email server that is not a refusal.
SERVER_UNAVAILABLE_TEXT = "Email is not available now. Try again later."

# The JSON-RPC errors of an MCP server for a tool that it does not have:
# "method not found", and "invalid params" (the MCP SDK of the platform).
UNKNOWN_TOOL_CODES = frozenset({-32601, -32602})

#: Codes of the errors of the runtime. The refusal reasons of the platform
#: and the codes of :class:`~nerve.artifacts.bundle.BundleRefusal` are codes too.
FILE_EMPTY = "file_empty"
FILE_TOO_LARGE = "file_too_large"
FILE_UNREADABLE = "file_unreadable"
NO_WORKSPACE = "no_workspace"
RELAY_MISSING = "relay_missing"
#: The code of a refusal reason that this runtime does not know. The
#: reason itself is a text of the platform, so it goes into no result and
#: no log line.
OTHER_REFUSAL = "other_refusal"
OTHER_REFUSAL_SENTENCE = "The platform refused the file. The file was not attached."
#: The code of the platform for a file name that a file of an email cannot
#: have. The runtime checks the same rules before it calls.
NAME_INVALID = "attachment_name_invalid"

INVALID_ANSWER_SENTENCE = (
    "The platform answer was not valid. The file was not attached; try again later."
)
OTHER_ERROR_SENTENCE = (
    "The platform answered with an error. The file was not attached; try again later."
)
UNAVAILABLE_SENTENCE = (
    "The platform did not answer. The file was not attached; try again in a minute."
)
SERVER_MISSING_SENTENCE = (
    "This agent has no email tools (the MCP server email), so it cannot attach files to email. "
    "Sending email may be off for the agent."
)
SERVER_REFUSED_SENTENCE = (
    "The MCP gateway did not let this agent attach files to email: the policy of the tenant does "
    "not allow the email tools, or the gateway has no working credential for them. An admin can "
    "check the email tools of the agent."
)
UPLOAD_ORIGINS_MISSING_SENTENCE = (
    "Attaching files to email is not configured on this agent: email.upload_origins names no "
    "object store."
)
UPLOAD_ORIGIN_SENTENCE = (
    "The platform returned an upload address outside the configured object store "
    "(email.upload_origins). Nothing was uploaded to it."
)
RELAY_MISSING_SENTENCE = (
    "Attaching files to email is not configured on this agent: the environment of Nerve names no "
    "egress proxy (HTTPS_PROXY) for the upload."
)
UNREADABLE_SENTENCE = "The file cannot be read. The file was not attached."
CLIENT_SENTENCE = (
    "The upload could not be prepared on this machine. The file was not attached."
)
# The sentence of each refusal of the path rules. The texts of a
# :class:`~nerve.artifacts.bundle.BundleError` can name the path.
_FILE_SENTENCES: dict[BundleRefusal, str] = {
    BundleRefusal.INVALID_PATH: (
        "The path is not valid: it is empty, it has a '..' name, or it has a character that a "
        "workspace path cannot have. Give the path from the workspace down to the file."
    ),
    BundleRefusal.PATH_TOO_LONG: "The path is too long.",
    BundleRefusal.OUTSIDE_WORKSPACE: (
        "The path is outside the workspace. Give the path from the workspace down to the file."
    ),
    BundleRefusal.WORKSPACE_ROOT: "The path is the workspace itself, not a file.",
    BundleRefusal.NOT_FOUND: "The file does not exist, or it cannot be read.",
    BundleRefusal.HIDDEN: (
        "A path through a hidden file or folder cannot be attached. Copy the file to a path without "
        "a name that starts with a dot first (for example, a file under .uploads/)."
    ),
    BundleRefusal.LINK: (
        "The path goes through a symbolic link. Give the path of the file itself, without a link."
    ),
    BundleRefusal.UNSUPPORTED: "The path is a folder, not a file.",
    BundleRefusal.SPECIAL_FILE: "The path is not a regular file.",
}
FILE_REFUSED_SENTENCE = "The file cannot be attached."


class AttachmentError(Exception):
    """An attachment that did not end. ``message`` is a fixed sentence for
    the model and for a person: it never holds an upload link, a text of the
    platform, or the name or the path of the file."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


@dataclass(frozen=True)
class Attached:
    """A file that the platform holds for one email of the agent."""

    attachment_id: str
    name: str
    media_type: str
    size: int


# --- When it exists --------------------------------------------------------


def upload_origins_of(config: Any) -> frozenset[tuple[str, str, int]]:
    """``email.upload_origins`` as ``(scheme, host, port)``: in external mode
    only, where the MCP gateway's catalog gives the email server."""
    from nerve.gateway.auth import is_external_mode

    if not is_external_mode():
        return frozenset()
    return allowed_upload_origins(config.email.upload_origins)


def email_server_url(servers: Any) -> str | None:
    """The address of the ``email`` server among the MCP servers of the
    catalog, or None."""
    for server in servers or ():
        if (
            getattr(server, "name", "") == EMAIL_SERVER_ID
            and getattr(server, "enabled", True)
            and getattr(server, "url", None)
        ):
            return str(server.url)
    return None


def attach_offered(config: Any, servers: Any) -> bool:
    """Whether the model has ``attach_email_file``: external mode, with
    ``email.upload_origins`` set and the ``email`` server in ``servers``."""
    return email_server_url(servers) is not None and bool(upload_origins_of(config))


#: The rules of the mail service for the name of a file: at most 255 bytes
#: of UTF-8, an extension after the last dot, no white space at the start or
#: the end, no ``/`` or ``\``, and no control, format or line separator
#: character.
MAX_NAME_BYTES = 255
_NAME_REFUSED_CATEGORIES = frozenset({"Cc", "Cf", "Zl", "Zp"})


def valid_name(name: str) -> bool:
    """Whether ``name`` can be the name of a file of an email. The runtime
    never changes a name: a name that fails is refused."""
    if not name or name.strip() != name or "/" in name or "\\" in name:
        return False
    try:
        if len(name.encode("utf-8")) > MAX_NAME_BYTES:
            return False
    except UnicodeEncodeError:
        return False
    if any(unicodedata.category(c) in _NAME_REFUSED_CATEGORIES for c in name):
        return False
    dot = name.rfind(".")
    return dot >= 0 and len(name) - dot > 1


def media_type_of(name: str) -> str:
    """The media type of a file, from the extension of its name."""
    return MAIL_MEDIA_TYPES.get(PurePosixPath(name).suffix.lower(), DEFAULT_MEDIA_TYPE)


# --- Answers of the server -------------------------------------------------


# The headers of the link, exactly these three (names in any case), with
# the values of the file.
HEADER_CONTENT_LENGTH = "content-length"
HEADER_CHECKSUM = "x-amz-checksum-sha256"
HEADER_IF_NONE_MATCH = "if-none-match"
IF_NONE_MATCH_ANY = "*"
# An RFC 3339 date and time with a zone, as the platform writes one. The
# date and the time are checked when they are read; the offset of the zone
# here (hours 00 to 23, minutes 00 to 59).
_RFC3339 = re.compile(
    r"(?P<date>\d{4}-\d{2}-\d{2})[Tt](?P<time>\d{2}:\d{2}:\d{2})(?:\.(?P<fraction>\d+))?"
    r"(?P<zone>[Zz]|[+-](?:[01]\d|2[0-3]):[0-5]\d)"
)
# The digits of a fraction of a second that Python reads. More digits are
# cut, which changes the time by less than a microsecond.
_FRACTION_DIGITS = 6


def _invalid_answer(field: str) -> AttachmentError:
    logger.warning(
        "Email attachment: the field %s of the answer of %s is not valid",
        field,
        TOOL_BEGIN_ATTACHMENT,
    )
    return AttachmentError(PLATFORM_ERROR, INVALID_ANSWER_SENTENCE)


def _refusal(text: str) -> AttachmentError:
    """The error of a tool result with ``isError``: the fixed sentence of a
    refusal reason that this runtime knows, else a fixed sentence. No text
    of the answer goes into the error."""
    try:
        data = json.loads(text)
    except ValueError:
        data = None
    if isinstance(data, dict) and isinstance(data.get("reason"), str):
        reason = data["reason"]
        sentence = REFUSAL_SENTENCES.get(reason)
        if sentence is not None:
            return AttachmentError(reason, sentence)
        return AttachmentError(OTHER_REFUSAL, OTHER_REFUSAL_SENTENCE)
    if text.strip() == SERVER_UNAVAILABLE_TEXT:
        return AttachmentError(PLATFORM_UNAVAILABLE, UNAVAILABLE_SENTENCE)
    return AttachmentError(PLATFORM_ERROR, OTHER_ERROR_SENTENCE)


async def _begin(server: ToolCaller, arguments: dict[str, Any]) -> dict[str, Any]:
    """Call ``begin_attachment`` and return its result object, from the JSON
    of its text. The whole call has ``CALL_TIMEOUT_SECONDS``, and the records
    of the HTTP loggers are emptied while it runs: the answer holds the
    upload link."""
    from nerve.mcp_gateway import POLICY_REFUSED, GatewayCallError

    try:
        with uploading():
            async with asyncio.timeout(CALL_TIMEOUT_SECONDS):
                result = await server.call_tool(
                    TOOL_BEGIN_ATTACHMENT, arguments, timeout=CALL_TIMEOUT_SECONDS
                )
    except GatewayCallError as e:
        if e.code == POLICY_REFUSED:
            raise AttachmentError(SERVER_REFUSED, SERVER_REFUSED_SENTENCE) from None
        if e.code in UNKNOWN_TOOL_CODES:
            # An email server of a release without attachments.
            raise AttachmentError(ATTACHMENTS_OFF, ATTACHMENTS_OFF_SENTENCE) from None
        logger.warning(
            "Email attachment: %s did not answer (%s)",
            TOOL_BEGIN_ATTACHMENT,
            type(e).__name__,
        )
        raise AttachmentError(PLATFORM_UNAVAILABLE, UNAVAILABLE_SENTENCE) from None
    except TimeoutError:
        logger.warning(
            "Email attachment: %s did not answer in time", TOOL_BEGIN_ATTACHMENT
        )
        raise AttachmentError(PLATFORM_UNAVAILABLE, UNAVAILABLE_SENTENCE) from None
    if result.is_error:
        raise _refusal(result.text)
    try:
        data = json.loads(result.text)
    except ValueError:
        data = None
    if not isinstance(data, dict):
        raise _invalid_answer("result")
    return data


def _printable(value: str) -> bool:
    """Only printable ASCII without a space (0x21 to 0x7E): no control
    character, no DEL, nothing outside ASCII."""
    return all(0x21 <= ord(c) <= 0x7E for c in value)


@dataclass(frozen=True)
class _Link:
    url: str
    headers: dict[str, str]


def _attachment_id(data: dict[str, Any]) -> str:
    value = data.get("attachmentId")
    try:
        if isinstance(value, str) and str(uuid.UUID(value)) == value:
            return value
    except ValueError:
        pass
    raise _invalid_answer("attachmentId")


def _link_url(data: dict[str, Any], origins: frozenset[tuple[str, str, int]]) -> str:
    """The upload link: an absolute ``http`` or ``https`` address of printable
    ASCII, of at most ``MAX_LINK_URL_CHARS``, with an origin of ``origins``."""
    value = data.get("url")
    if (
        not isinstance(value, str)
        or len(value) > MAX_LINK_URL_CHARS
        or not _printable(value)
    ):
        raise _invalid_answer("url")
    origin = upload_origin(value)
    if origin is None:
        raise _invalid_answer("url")
    if origin not in origins:
        logger.warning(
            "Email attachment: the upload link is outside email.upload_origins"
        )
        raise AttachmentError(UPLOAD_ORIGIN_REFUSED, UPLOAD_ORIGIN_SENTENCE)
    return value


def _link_headers(data: dict[str, Any], size: int, sha256: str) -> dict[str, str]:
    """The headers of the link: exactly ``Content-Length`` with the size,
    ``x-amz-checksum-sha256`` with the checksum and ``If-None-Match: *``
    (names in any case, values exactly), as the ``PUT`` sends them."""
    headers = data.get("headers")
    required = {
        HEADER_CONTENT_LENGTH: str(size),
        HEADER_CHECKSUM: checksum_header(sha256),
        HEADER_IF_NONE_MATCH: IF_NONE_MATCH_ANY,
    }
    if (
        not isinstance(headers, dict)
        or not all(isinstance(name, str) for name in headers)
        or {name.lower(): value for name, value in headers.items()} != required
        or len(headers) != len(required)
    ):
        raise _invalid_answer("headers")
    return dict(headers)


def _expiry(data: dict[str, Any]) -> None:
    """The end of the link: an RFC 3339 date and time with a zone, not
    passed. The platform signs the lifetime of the link; this check only
    keeps a link that has ended from being used."""
    value = data.get("expiresAt")
    match = _RFC3339.fullmatch(value) if isinstance(value, str) else None
    if match is not None:
        fraction = (match["fraction"] or "")[:_FRACTION_DIGITS]
        text = f"{match['date']}T{match['time']}{'.' + fraction if fraction else ''}{match['zone']}"
        try:
            when = datetime.fromisoformat(text.replace("z", "Z"))
        except ValueError:
            when = None
        if when is not None and when > datetime.now(UTC):
            return
    raise _invalid_answer("expiresAt")


def _answer(
    data: dict[str, Any],
    size: int,
    sha256: str,
    origins: frozenset[tuple[str, str, int]],
) -> tuple[str, _Link]:
    """The attachment ID and the upload link of an answer of
    ``begin_attachment``, each field checked before any byte is sent."""
    attachment_id = _attachment_id(data)
    url = _link_url(data, origins)
    headers = _link_headers(data, size, sha256)
    _expiry(data)
    return attachment_id, _Link(url=url, headers=headers)


# --- The file --------------------------------------------------------------


def _file_error(error: BundleError) -> AttachmentError:
    return AttachmentError(
        error.code.value, _FILE_SENTENCES.get(error.code, FILE_REFUSED_SENTENCE)
    )


def _changed() -> AttachmentError:
    return AttachmentError(
        BundleRefusal.CHANGED.value,
        "The file changed while it was attached. Attach it again when it does not change.",
    )


def _describe(workspace: Path | str, path: str) -> WorkspaceFile:
    try:
        return describe_workspace_file(workspace, path)
    except BundleError as e:
        raise _file_error(e) from None


def _open(described: WorkspaceFile) -> BinaryIO:
    try:
        return open_workspace_file(described)
    except BundleError as e:
        # The described file has at most MAX_ATTACHMENT_BYTES: a file over
        # the limit of a bundle file is another file.
        if e.code in (BundleRefusal.CHANGED, BundleRefusal.FILE_TOO_LARGE):
            raise _changed() from None
        raise _file_error(e) from None


def _hash(described: WorkspaceFile) -> str:
    """The SHA-256 (lowercase hexadecimal) of the file, read through
    :func:`~nerve.artifacts.bundle.open_workspace_file`."""
    size = described.file.size
    digest = hashlib.sha256()
    count = 0
    try:
        with _open(described) as handle:
            while count <= size:
                chunk = handle.read(CHUNK_BYTES)
                if not chunk:
                    break
                digest.update(chunk)
                count += len(chunk)
    except OSError:
        raise AttachmentError(FILE_UNREADABLE, UNREADABLE_SENTENCE) from None
    if count != size:
        raise _changed()
    return digest.hexdigest()


def _size_text(size: int) -> str:
    if size < 1000:
        return f"{size} bytes"
    if size < MB:
        return f"{size / 1000:.0f} KB"
    return f"{size / MB:.1f} MB"


async def _chunks(handle: BinaryIO, size: int) -> AsyncIterator[bytes]:
    """The first ``size`` bytes of ``handle``, in chunks. Fewer bytes on disk
    end the upload with an error."""
    left = size
    while left > 0:
        chunk = await asyncio.to_thread(handle.read, min(CHUNK_BYTES, left))
        if not chunk:
            raise _changed()
        left -= len(chunk)
        yield chunk


# --- The upload ------------------------------------------------------------


def relay_for(origins: frozenset[tuple[str, str, int]]) -> str | None:
    """The general egress relay of the upload: the ``https`` proxy of the
    environment (``HTTPS_PROXY``, else ``ALL_PROXY``, in either case), with
    ``http://`` before a value without a scheme, as httpx reads a proxy of
    the environment. None when every origin is a loopback host (a local
    stack), which needs no relay. ``NO_PROXY`` is not read: no origin of the
    object store goes out directly. Raises :class:`AttachmentError` when a
    relay is needed and the environment names none."""
    if all(is_loopback_host(host) for _, host, _ in origins):
        return None
    proxies = urllib.request.getproxies_environment()
    relay = proxies.get("https") or proxies.get("all")
    if not relay:
        raise AttachmentError(RELAY_MISSING, RELAY_MISSING_SENTENCE)
    return relay if "://" in relay else f"http://{relay}"


def upload_client(origins: frozenset[tuple[str, str, int]]) -> httpx.AsyncClient:
    """The HTTP client of the upload: through :func:`relay_for` only, no
    redirect, and the timeouts of an artifact upload. Of the other settings
    of the environment, it uses only the certificate authorities
    (``SSL_CERT_FILE``, ``SSL_CERT_DIR``), as the other HTTP clients of
    Nerve do. Raises :class:`AttachmentError`."""
    relay = relay_for(origins)
    try:
        return httpx.AsyncClient(
            trust_env=False,
            verify=httpx.create_ssl_context(trust_env=True),
            proxy=relay,
            follow_redirects=False,
            timeout=httpx.Timeout(
                UPLOAD_TIMEOUT_SECONDS, connect=UPLOAD_CONNECT_TIMEOUT_SECONDS
            ),
        )
    except Exception as e:  # noqa: BLE001 - the text of an error can hold the relay address
        logger.warning(
            "Email attachment: the upload client cannot be made (%s)", type(e).__name__
        )
        raise AttachmentError(UPLOAD_FAILED, CLIENT_SENTENCE) from None


async def _close(close: Callable[[], Awaitable[None]], what: str) -> None:
    """Close a client after the attachment. An error of the close changes
    nothing of the attachment: it is logged by its type only."""
    try:
        await close()
    except Exception as e:  # noqa: BLE001 - the text of an error can hold an address
        logger.warning(
            "Email attachment: the %s did not close (%s)", what, type(e).__name__
        )


async def _put(http: httpx.AsyncClient, link: _Link, described: WorkspaceFile) -> None:
    """Send the file to its link: a ``PUT`` with the headers of the link,
    ``Host`` and the bytes of the file, and no other header. Only the status
    of the answer is read."""
    handle = await asyncio.to_thread(_open, described)
    try:
        with uploading():
            async with asyncio.timeout(UPLOAD_TIMEOUT_SECONDS):
                request = httpx.Request(
                    "PUT",
                    link.url,
                    headers=link.headers,
                    content=_chunks(handle, described.file.size),
                )
                response = await http.send(request, stream=True)
                status = response.status_code
                await response.aclose()
    except AttachmentError:
        raise
    except TimeoutError:
        raise AttachmentError(
            UPLOAD_FAILED,
            f"The upload of the file took longer than {int(UPLOAD_TIMEOUT_SECONDS)} seconds.",
        ) from None
    except Exception as e:  # noqa: BLE001 - the text of an error can hold the link
        raise AttachmentError(
            UPLOAD_FAILED, f"The upload of the file failed ({type(e).__name__})."
        ) from None
    finally:
        handle.close()
    if not 200 <= status < 300:
        raise AttachmentError(
            UPLOAD_FAILED,
            f"The upload of the file was refused with HTTP {status}. "
            "If the file changed while it was attached, attach it again.",
        )


# --- The attachment --------------------------------------------------------


async def attach_file(
    workspace: Path | str,
    path: Any,
    *,
    server: ToolCaller,
    upload_origins: frozenset[tuple[str, str, int]],
    http: httpx.AsyncClient | None = None,
) -> Attached:
    """Attach the file ``path`` (relative to ``workspace``, or absolute below
    it) for one email: describe and hash it, make the upload client,
    ``begin_attachment``, and the upload. Raises :class:`AttachmentError`."""
    if not isinstance(path, str) or not path.strip():
        raise AttachmentError(
            INVALID_ARGUMENTS, "Give the workspace path of the file to attach."
        )
    if not upload_origins:
        raise AttachmentError(UPLOAD_ORIGINS_MISSING, UPLOAD_ORIGINS_MISSING_SENTENCE)
    described = await asyncio.to_thread(_describe, workspace, path)
    size = described.file.size
    if size == 0:
        raise AttachmentError(
            FILE_EMPTY, "The file is empty. An attached file must have at least 1 byte."
        )
    if size > MAX_ATTACHMENT_BYTES:
        raise AttachmentError(
            FILE_TOO_LARGE,
            f"The file has {_size_text(size)}. One file of an email can have at most "
            f"{MAX_ATTACHMENT_BYTES // MB} MB. {TOTAL_LIMIT_SENTENCE}",
        )
    name = described.name
    if not valid_name(name):
        raise AttachmentError(NAME_INVALID, REFUSAL_SENTENCES[NAME_INVALID])
    sha256 = await asyncio.to_thread(_hash, described)
    media_type = media_type_of(name)

    # The client before the platform keeps a pending attachment.
    client = upload_client(upload_origins) if http is None else http
    try:
        data = await _begin(
            server,
            {
                "name": name,
                "mediaType": media_type,
                "sizeBytes": size,
                "sha256": sha256,
            },
        )
        attachment_id, link = _answer(data, size, sha256, upload_origins)
        await _put(client, link, described)
    finally:
        if http is None:
            await _close(client.aclose, "upload client")
    return Attached(
        attachment_id=attachment_id, name=name, media_type=media_type, size=size
    )


# What the tool needs of the engine: the MCP servers of the catalog.
ServerFactory = Callable[[str], Any]


def _gateway_server(url: str) -> Any:
    from nerve.mcp_gateway import McpGatewayServer

    return McpGatewayServer(url, timeout=CALL_TIMEOUT_SECONDS)


async def attach_email_file(
    *,
    workspace: Path | str | None,
    servers: list[Any],
    path: Any,
    upload_origins: frozenset[tuple[str, str, int]] = frozenset(),
    server_factory: ServerFactory | None = None,
    http: httpx.AsyncClient | None = None,
) -> Attached:
    """The attachment of the tool ``attach_email_file``: find the ``email``
    server in ``servers`` (the catalog of the engine), attach, and close the
    client. Raises :class:`AttachmentError`."""
    if not workspace:
        raise AttachmentError(
            NO_WORKSPACE, "This session has no workspace, so it cannot attach files."
        )
    if not upload_origins:
        raise AttachmentError(UPLOAD_ORIGINS_MISSING, UPLOAD_ORIGINS_MISSING_SENTENCE)
    url = email_server_url(servers)
    if url is None:
        raise AttachmentError(SERVER_MISSING, SERVER_MISSING_SENTENCE)
    server = (server_factory or _gateway_server)(url)
    try:
        return await attach_file(
            workspace, path, server=server, upload_origins=upload_origins, http=http
        )
    finally:
        close: Callable[[], Awaitable[None]] | None = getattr(server, "close", None)
        if close is not None:
            await _close(close, "client of the email server")


def result_text(attached: Attached) -> str:
    """The text of the tool result: the attachment ID and how to send it. No
    upload link, and no name or path of the file: the model gave the path,
    and the result also goes to logs and audit trails of the transports."""
    return (
        f"Attached the file ({_size_text(attached.size)}) for one email.\n"
        f"Attachment ID: {attached.attachment_id}\n"
        f"To send the file, give this ID in attachments of {SEND_TOOL}, for example "
        f'attachments: ["{attached.attachment_id}"], with the IDs of the other files of the same '
        "email. Each ID is for one email of this agent. An ID that is not sent soon expires: then "
        "attach the file again.\n"
        f"{TOTAL_LIMIT_SENTENCE}"
    )
