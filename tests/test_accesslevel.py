# SPDX-FileCopyrightText: 2021-2023 Constantine Evans <qslib@mb.costi.net>
# SPDX-License-Identifier: EUPL-1.2

import pytest

from qslib.machine import _parse_access_level
from qslib.scpi_commands import AccessLevel

levels = ["Guest", "Observer", "Controller", "Administrator", "Full"]

invalid = 5


@pytest.mark.parametrize(
    ("response", "expected"),
    [
        (
            "-level=Observer -limit=Controller -exclusive=false -stealth=false",
            (AccessLevel("Observer"), False, False),
        ),
        ("-stealth=True -exclusive=True Full", (AccessLevel("Full"), True, True)),
    ],
)
def test_parse_access_level(response: str, expected: tuple[AccessLevel, bool, bool]) -> None:
    assert _parse_access_level(response) == expected


@pytest.mark.parametrize(
    "response",
    [
        "",
        "-level=Bogus -exclusive=false",
        "ERR? Observer",
        "-exclusive=false -stealth=false",
    ],
)
def test_parse_access_level_invalid(response: str) -> None:
    with pytest.raises(ValueError):
        _parse_access_level(response)


def test_access():
    for l1 in levels:
        for l2 in levels:
            assert (AccessLevel(l1) < AccessLevel(l2)) == (levels.index(l1) < levels.index(l2))
            assert (AccessLevel(l1) <= AccessLevel(l2)) == (levels.index(l1) <= levels.index(l2))
            assert (AccessLevel(l1) > AccessLevel(l2)) == (levels.index(l1) > levels.index(l2))
            assert (AccessLevel(l1) >= AccessLevel(l2)) == (levels.index(l1) >= levels.index(l2))
            assert (AccessLevel(l1) == AccessLevel(l2)) == (levels.index(l1) == levels.index(l2))
            assert (AccessLevel(l1) < l2) == (levels.index(l1) < levels.index(l2))
            assert (AccessLevel(l1) <= l2) == (levels.index(l1) <= levels.index(l2))
            assert (AccessLevel(l1) > l2) == (levels.index(l1) > levels.index(l2))
            assert (AccessLevel(l1) >= l2) == (levels.index(l1) >= levels.index(l2))
            assert (AccessLevel(l1) == l2) == (levels.index(l1) == levels.index(l2))
        with pytest.raises(ValueError):
            AccessLevel(l1) > invalid  # type: ignore
        with pytest.raises(ValueError):
            AccessLevel(l1) >= invalid  # type: ignore
        with pytest.raises(ValueError):
            AccessLevel(l1) < invalid  # type: ignore
        with pytest.raises(ValueError):
            AccessLevel(l1) <= invalid  # type: ignore
        assert not (AccessLevel(l1) == invalid)  # type: ignore
        assert str(AccessLevel(l1)) == l1
