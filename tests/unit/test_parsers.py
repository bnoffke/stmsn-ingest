import pandas as pd
import pytest

from stmsn_ingest.sources.webfiles.parsers import (
    FileParseError,
    find_header_row,
    normalize_column_names,
    read_file,
)


def test_find_header_row_skips_preamble():
    df = pd.DataFrame(
        [
            ["Title", None, None, None],
            [None, None, None, None],
            ["Parcel", "Owner", "Address", "Total"],
            ["1", "a", "b", "c"],
        ]
    )
    assert find_header_row(df) == 2


def test_find_header_row_raises_when_absent():
    df = pd.DataFrame([[None, None, None], ["x", None, None]])
    with pytest.raises(FileParseError):
        find_header_row(df)


def test_normalize_column_names():
    df = pd.DataFrame(columns=["Parcel Number", " Total-Taxes ", "OWNER"])
    assert list(normalize_column_names(df).columns) == [
        "parcel_number",
        "total_taxes",
        "owner",
    ]


def test_read_file_csv(tmp_path):
    p = tmp_path / "data.csv"
    p.write_text("Parcel Number,Total Taxes\n1,100\n2,200\n")
    df, rows = read_file(p)
    assert rows == 2
    assert list(df.columns) == ["parcel_number", "total_taxes"]


def test_read_file_xlsx_with_header_detection(tmp_path):
    p = tmp_path / "data.xlsx"
    raw = pd.DataFrame(
        [
            ["City of Madison Tax Roll", None, None],
            ["Parcel", "Owner", "Total"],
            [1, "a", 100],
            [2, "b", 200],
        ]
    )
    raw.to_excel(p, index=False, header=False)
    df, rows = read_file(p)
    assert rows == 2
    assert list(df.columns) == ["parcel", "owner", "total"]


def test_read_file_unsupported_type(tmp_path):
    p = tmp_path / "data.pdf"
    p.write_text("x")
    with pytest.raises(FileParseError):
        read_file(p)
