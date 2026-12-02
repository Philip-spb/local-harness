import pytest

from local_harness.sandbox import sandbox_stop_confirmed

SANDBOX_ID = "c552b500-78cc-429a-8ee8-c4784ae9a69d"
VALID_IMAGE = "sha256:" + "a" * 64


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
