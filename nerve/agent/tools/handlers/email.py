"""Email tool handler: attach_email_file.

The tool uploads a workspace file to the platform for one email that the
agent sends with the tools of the ``email`` server of the MCP gateway
(``nerve/email_attachments.py``). It exists only in external mode with
``email.upload_origins`` set and the ``email`` server in the catalog
(``config_excluded_tools``).

The result text has the attachment ID and how to give it to the send tool.
Neither the text nor ``structured`` has the upload link.
"""

from __future__ import annotations

import logging

from nerve.agent.tools.registry import ToolContext, ToolResult, ToolSpec
from nerve.agent.tools.schemas import ATTACH_EMAIL_FILE_SCHEMA
from nerve.config import get_config
from nerve.email_attachments import (
    ATTACH_TOOL,
    MAX_ATTACHMENT_BYTES,
    MB,
    SEND_TOOL,
    TOTAL_LIMIT_SENTENCE,
    AttachmentError,
    attach_email_file,
    result_text,
    upload_origins_of,
)

logger = logging.getLogger(__name__)


async def attach_email_file_handler(ctx: ToolContext, args: dict) -> ToolResult:
    """Attach ``args["path"]`` for one email."""
    servers = ctx.engine.current_mcp_servers() if ctx.engine is not None else []
    config = ctx.config if ctx.config is not None else get_config()
    try:
        attached = await attach_email_file(
            workspace=ctx.workspace,
            servers=servers,
            path=args.get("path"),
            upload_origins=upload_origins_of(config),
        )
    except AttachmentError as e:
        logger.info("Email attachment refused (%s)", e.code)
        return ToolResult.text(
            f"Not attached: {e.message}",
            is_error=True,
            structured={"error": {"code": e.code, "message": e.message}},
        )
    return ToolResult.text(
        result_text(attached),
        structured={
            "attachment_id": attached.attachment_id,
            "name": attached.name,
            "media_type": attached.media_type,
            "size": attached.size,
        },
    )


ATTACH_EMAIL_FILE_SPEC = ToolSpec(
    name=ATTACH_TOOL,
    description=(
        f"Attach a workspace file to an email that you send with {SEND_TOOL}: the file is uploaded "
        f"and you get an attachment ID to give in the attachments argument of {SEND_TOOL}. One "
        f"file can have at most {MAX_ATTACHMENT_BYTES // MB} MB. {TOTAL_LIMIT_SENTENCE} Each ID is "
        "for one email of this agent and expires when it is not sent soon. The mail service does "
        "not send some types of files, such as .exe and .bat files. The recipients see the file name."
    ),
    input_schema=ATTACH_EMAIL_FILE_SCHEMA,
    handler=attach_email_file_handler,
)

EMAIL_SPECS = [ATTACH_EMAIL_FILE_SPEC]
