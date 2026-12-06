import json

from retailflow.dbt_results import parse_results


def test_parse_run_results(tmp_path):
    path = tmp_path / "run_results.json"
    path.write_text(
        json.dumps(
            {
                "metadata": {
                    "invocation_id": "inv-1",
                    "generated_at": "2026-01-02T03:04:05.123456Z",
                },
                "results": [
                    {
                        "unique_id": "model.retailflow.fct_sales",
                        "status": "success",
                        "failures": None,
                        "execution_time": 0.5,
                        "message": "OK",
                    },
                    {
                        "unique_id": "test.retailflow.unique_fct_sales_transaction_id.abc",
                        "status": "fail",
                        "failures": 3,
                        "execution_time": 0.1,
                        "message": "Got 3 results",
                    },
                ],
            }
        )
    )
    rows = parse_results(path)
    assert rows[0][3:6] == ("model", "fct_sales", "success")
    assert rows[1][3] == "test" and rows[1][5] == "fail" and rows[1][6] == 3
    assert rows[1][1].isoformat() == "2026-01-02T03:04:05.123456"


def test_parse_source_freshness(tmp_path):
    path = tmp_path / "sources.json"
    path.write_text(
        json.dumps(
            {
                "metadata": {"invocation_id": "inv-2", "generated_at": "2026-01-02T03:04:05Z"},
                "results": [
                    {
                        "unique_id": "source.retailflow.raw.sales",
                        "status": "warn",
                        "max_loaded_at_time_ago_in_s": 90000.0,
                        "execution_time": 0.2,
                    }
                ],
            }
        )
    )
    (row,) = parse_results(path)
    assert row[3] == "source_freshness" and row[5] == "warn"
    assert row[8] == "max_loaded_at 90000s ago"
