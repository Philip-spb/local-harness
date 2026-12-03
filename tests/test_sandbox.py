from dataclasses import replace

import pytest

from local_harness.process import CleanupReceipt
from local_harness.sandbox import sandbox_stop_confirmed

SANDBOX_ID = "c552b500-78cc-429a-8ee8-c4784ae9a69d"
VALID_IMAGE = "sha256:" + "a" * 64


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("sandbox_id", None),
        ("sandbox_id", "malformed"),
        ("identity_confirmed_before_stop", False),
        ("identity_confirmed_before_stop", 1),
        ("stop_command", "not_requested"),
        ("stop_command", "failed"),
        ("termination_confirmed", False),
        ("stopped_confirmed", False),
        ("zero_sessions_confirmed", False),
        ("client_reaped", False),
        ("readers_closed", False),
        ("deadline_met", False),
        ("errors", ["synthetic cleanup failure"]),
        ("errors", None),
        ("errors", False),
        ("errors", 0),
        ("errors", ""),
        ("errors", ()),
        ("errors", {}),
    ],
)
def test_cleanup_receipt_requires_every_item_of_evidence(field, value):
    receipt = CleanupReceipt(
        SANDBOX_ID,
        identity_confirmed_before_stop=True,
        stop_command="succeeded",
        termination_confirmed=True,
        stopped_confirmed=True,
        zero_sessions_confirmed=True,
        client_reaped=True,
        readers_closed=True,
        deadline_met=True,
    )
    assert receipt.complete
    rejected = replace(receipt, **{field: value})
    assert not rejected.complete
    if field == "errors":
        assert rejected.legacy_stop == "succeeded"


@pytest.mark.parametrize(
    ("report", "expected_id", "confirmed"),
    [
        ({"id": SANDBOX_ID, "state": "stopped", "sessions": 0}, SANDBOX_ID, True),
        ({"id": SANDBOX_ID, "state": "stopped", "sessions": 0}, None, False),
        ({"state": "stopped", "sessions": 0}, SANDBOX_ID, False),
        ({"id": SANDBOX_ID, "state": "stopped"}, SANDBOX_ID, False),
        ({"id": SANDBOX_ID, "state": "stopped", "sessions": False}, SANDBOX_ID, False),
    ],
)
def test_sandbox_stop_confirmed_requires_explicit_evidence(
    report, expected_id, confirmed
):
    assert sandbox_stop_confirmed(report, expected_id) is confirmed


@pytest.mark.parametrize(
    ("image_evidence", "expected_image", "confirmed"),
    [
        pytest.param({"image_digest": VALID_IMAGE}, VALID_IMAGE, True, id="match"),
        pytest.param(
            {"image_digest": "sha256:" + "b" * 64},
            VALID_IMAGE,
            False,
            id="different-digests",
        ),
        pytest.param(
            {"image_digest": "not-a-digest"},
            "not-a-digest",
            False,
            id="matching-malformed-digests",
        ),
        pytest.param(
            {"image_digest": VALID_IMAGE},
            "not-a-digest",
            False,
            id="malformed-expected-digest",
        ),
        pytest.param({}, VALID_IMAGE, False, id="missing-reported-digest"),
        pytest.param(
            {"image_digest": 1}, VALID_IMAGE, False, id="wrong-reported-digest-type"
        ),
        pytest.param({}, None, True, id="optional-missing-digest"),
        pytest.param(
            {"image_digest": "not-a-digest"}, None, True, id="optional-malformed-digest"
        ),
    ],
)
def test_sandbox_stop_confirmed_validates_expected_image(
    image_evidence, expected_image, confirmed
):
    report = {"id": SANDBOX_ID, "state": "stopped", "sessions": 0, **image_evidence}
    assert (
        sandbox_stop_confirmed(report, SANDBOX_ID, expected_image=expected_image)
        is confirmed
    )
