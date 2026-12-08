# Strata

Strata builds training data using only the information available when each prediction would have been made. It uses a Rust engine and works with Polars tables in Python.

For example, a company’s March earnings might first be published in April and corrected in May. Strata tracks two dates for each value. `event_time` is the date the earnings describe. `knowledge_time` is when your system first had access to that version of the earnings.

## Run the demo

From the project folder, run the following command with Make and stable Rust (1.85 or newer) installed.

```sh
make demo
```

The demo generates its own data and tests a trading strategy twice. Watch how the strategy’s score changes when it has to wait until earnings are published.

## Use Strata in Python

With Python 3.10 or newer and Rust installed, run these commands from the project folder to install Strata and Polars and open Python.

```sh
python3 -m venv .venv
.venv/bin/python -m pip install '.[polars]'
.venv/bin/python
```

Paste the example below into Python. `predictions` contains the dates we want to look up. `earnings` contains two versions of the same quarter’s profit.

```python
from datetime import date

import polars as pl
import strata

predictions = pl.DataFrame({
    "company": ["ACME"] * 3,
    "ts": [date(2026, 4, 15), date(2026, 5, 1), date(2026, 5, 13)],
})
earnings = pl.DataFrame({
    "company": ["ACME", "ACME"],
    "event_time": [date(2026, 3, 31)] * 2,
    "knowledge_time": [date(2026, 4, 30), date(2026, 5, 12)],
    "profit_millions": [10, 8],
})

result = strata.point_in_time_join(predictions, earnings, entity="company", ts="ts")
print(result["profit_millions"].to_list())
```

The output is `[None, 10, 8]`. On April 15 the report was still unpublished. On May 1 the reported profit was 10 million. By May 13 the correction to 8 million was available.

To use your own data, replace the two tables, set `entity` to their shared ID column, and set `ts` to the prediction time column. For more about how Strata selects records, see the [architecture notes](docs/architecture.md).

## License

Apache-2.0
