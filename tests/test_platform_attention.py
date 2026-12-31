"""The report of what waits for a person, over the ``platform_attention`` operation.

``fixtures/channel_contract`` holds copies of three samples of the channel contract.
"""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from nerve.channels.hosted.contract import (
    PLATFORM_ATTENTION,
    PLATFORM_NOTIFY,
    Capabilities,
    Operation,
    OperationResult,
    PlatformAttentionItem,
    PlatformAttentionOperation,
    Rejected,
    validate_operation_result,
)
from nerve.channels.hosted.contract.model import MAX_ATTENTION_GENERATION
from nerve.channels.hosted.contract.wire import decode_record, dumps, encode_record

FIXTURES = Path(__file__).parent / "fixtures" / "channel_contract"
SAMPLE_SHA256 = {
    "capabilities_platform_attention.json": "6e278897206fadf26b335c908fa29cc07c0c8a5330089315b1284727b145846d",
    "operation_platform_attention.json": "81fb72756cefe21676c25f0b125f8a45d51e163ea427a507664b1b5ae5a016b5",
    "operation_result_platform_attention.json": "0a4d0b5e95578d052fe4326c71e619d352ce45514c82e3273e6c7a05b2c9cbaa",
}
TITLE = "Release checklist"
LONG_AGO = datetime(2026, 1, 1, tzinfo=UTC)


def sample(name: str) -> dict[str, Any]:
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


ANNOUNCEMENT = sample("capabilities_platform_attention.json")
OPERATION = sample("operation_platform_attention.json")["payload"]["operation"]
RESULT = sample("operation_result_platform_attention.json")["payload"]["operation_result"]


# ---------------------------------------------------------------------- #
#  The contract                                                            #
# ---------------------------------------------------------------------- #


class TestContract:
    @pytest.mark.parametrize("name", sorted(SAMPLE_SHA256))
    def test_the_copy_of_the_contract_sample_has_its_exact_bytes(self, name):
        assert hashlib.sha256((FIXTURES / name).read_bytes()).hexdigest() == SAMPLE_SHA256[name]

    def test_the_samples_decode_and_encode_to_the_same_json(self):
        capabilities = decode_record(Capabilities, ANNOUNCEMENT["payload"]["capabilities"])
        capabilities.validate()
        operation = decode_record(Operation, OPERATION)
        operation.platform_attention.validate()
        result = decode_record(OperationResult, RESULT)
        result.validate()
        validate_operation_result(operation, result)

        assert capabilities.operations == (PLATFORM_NOTIFY, PLATFORM_ATTENTION)
        assert encode_record(operation) == OPERATION
        assert encode_record(result) == RESULT

    def test_an_empty_list_keeps_its_members(self):
        empty = PlatformAttentionOperation(generation=1, reported_at=LONG_AGO)
        empty.validate()
        assert json.loads(dumps(empty)) == {
            "generation": 1, "reported_at": "2026-01-01T00:00:00Z", "more": False, "items": [],
        }

    @pytest.mark.parametrize("changes", [
        {"chat_id": ""}, {"chat_id": "c" * 129}, {"chat_id": "a\nb"},
        {"title": ""}, {"title": "é" * 121}, {"title": "a\x85b"}, {"title": "a\ud800"},
        {"kind": "notify"}, {"count": 0}, {"count": 1000},
        {"since": datetime(1, 1, 1, tzinfo=UTC)}, {"since": datetime(2026, 1, 1)},
        {"expires_at": datetime(1, 1, 1, tzinfo=UTC)},
    ], ids=str)
    def test_a_value_that_would_close_the_stream_is_refused(self, changes):
        item = {"chat_id": "c1", "title": TITLE, "kind": "plan", "count": 1, "since": LONG_AGO, **changes}
        with pytest.raises(Rejected) as error:
            PlatformAttentionOperation(1, LONG_AGO, False, (PlatformAttentionItem(**item),)).validate()
        assert TITLE not in str(error.value)

    def test_a_list_that_would_close_the_stream_is_refused(self):
        items = tuple(PlatformAttentionItem(f"c{n}", None, "plan", 1, LONG_AGO) for n in range(21))
        PlatformAttentionOperation(MAX_ATTENTION_GENERATION, LONG_AGO, True, items[:20]).validate()
        for operation in (
            PlatformAttentionOperation(1, LONG_AGO, False, items),
            PlatformAttentionOperation(1, LONG_AGO, False, items[:1] * 2),
            PlatformAttentionOperation(0, LONG_AGO),
            PlatformAttentionOperation(MAX_ATTENTION_GENERATION + 1, LONG_AGO),
            PlatformAttentionOperation(1),
        ):
            with pytest.raises(Rejected):
                operation.validate()

    @pytest.mark.parametrize(("kind", "members"), [
        (PLATFORM_ATTENTION, {"outcome": "succeeded"}),
        (PLATFORM_ATTENTION, {"outcome": "unsupported", "attention": RESULT["attention"]}),
        (PLATFORM_NOTIFY, {"outcome": "succeeded", "attention": RESULT["attention"]}),
        (PLATFORM_ATTENTION, {
            **RESULT, "target": {"conversation": {"id": "C1"}, "message": {"id": "1.2"}},
        }),
    ], ids=["no_output", "refusal_with_output", "other_kind", "target"])
    def test_an_answer_that_does_not_fit_is_refused(self, kind, members):
        with pytest.raises(Rejected):
            validate_operation_result(
                Operation(kind=kind), decode_record(OperationResult, {**members, "kind": kind}),
            )
