from pyspark.sql import SparkSession
from datetime import date

#turns all of the rows from the DataFrames data type and then turnt it into python dicts
def _rows(spark: SparkSession, sql: str, args: dict | None = None) -> list[dict]:
    return [r.asDict() for r in spark.sql(sql, args=args or {}).collect()]


# useful for finding the corresponding series_id that the user is looking to discuss because the user does not know specific series_id 
#in this query, the model is looking to match a certain phrase to either a series id title or someting in the notes to try to find a match 
def find_series(spark: SparkSession, catalog: str, query: str) -> dict:
    matches = _rows(
        spark, #ILIKE is just case insenstitve matching 
        f"""
        SELECT series_id, title, units, frequency, seasonal_adjustment
        FROM {catalog}.silver.series
        WHERE series_id ILIKE :pattern
           OR title     ILIKE :pattern 
           OR notes     ILIKE :pattern
        ORDER BY series_id
        """,
        {"pattern": f"%{query.strip()}%"},  #the user's qurety 
    )
    if matches:
        return {"query": query, "matched": True, "series": matches}

    all_series = _rows(
        spark,
        f"""
        SELECT series_id, title, units, frequency, seasonal_adjustment
        FROM {catalog}.silver.series
        ORDER BY series_id
        """,
    )
    return {
        "query": query,
        "matched": False,
        "note": "No keyword match. This is the full list of tracked series; pick the relevant one.",
        "series": all_series,
    }

#instructions for the model to use for find_series 
FIND_SERIES_SCHEMA = {
    "type": "function",
    "function": {
        "name": "find_series",
        "description": (
            "Search the tracked FRED series by keyword (matches series_id, title and notes). "
            "Use this first when the user describes a concept (e.g. 'inflation', 'jobs', "
            "'10-year yield') instead of giving a series_id. If nothing matches, the full "
            "list of tracked series is returned so you can choose the right one."
        ),
        "parameters": {
            "type": "object",
            "properties": {
                "query": {
                    "type": "string",
                    "description": "Keyword or short phrase, e.g. 'employment' or 'treasury'.",
                }
            },
            "required": ["query"],
        },
    },
} 



    
    # this it to check if it's a percentage or not 
def _is_percent(units: str | None) -> bool:
    return bool(units) and units.lower().startswith("percent")

# allows us to add months and convert the new result into a date object 
def _add_months(d: date, n: int) -> date:
    m = d.month - 1 + n
    return date(d.year + m // 12, m % 12 + 1, 1)

#formats the date object into a readable string. for example date(2026, 7, 1)	"Q"	 "Q3 2026"
def _period_label(period: date, frequency: str) -> str:
    if frequency == "Q":
        return f"Q{(period.month - 1) // 3 + 1} {period.year}"
    if frequency == "A":
        return str(period.year)
    return period.strftime("%B %Y")

#formats values 
def _fmt_value(value: float, units: str) -> str:
    if _is_percent(units):
        return f"{value:.2f}%"
    return f"{value:,.2f} ({units})"

#formates change in values 
def _fmt_change(abs_chg: float | None, pct_chg: float | None, units: str, vs_label: str) -> str | None:
    if abs_chg is None:
        return None 
    if _is_percent(units):
        return f"{abs_chg * 100:+.0f} bps vs {vs_label}"
    if pct_chg is None:
        return f"{abs_chg:+,.2f} vs {vs_label}"
    return f"{pct_chg:+.2f}% ({abs_chg:+,.2f}) vs {vs_label}"


_STEP_MONTHS = {"M": 1, "Q": 3, "A": 12}


# r
def get_series(spark: SparkSession, catalog: str, series_id: str, periods: int = 6) -> dict:
    series_id = series_id.strip().upper()
    periods = max(1, min(int(periods), 24))  # sets the max number of periods to 24 for now. monthly thats going to be 2 years, quarterly it will be 6 years 
    #grabbing all of the metadata from the silver rows that match the series_id  
    meta = _rows(
        spark,
        f"""
        SELECT title, units, frequency, seasonal_adjustment, last_updated
        FROM {catalog}.silver.series
        WHERE series_id = :series_id
        """,
        {"series_id": series_id},
    )
    if not meta: #couldn't find any rows 
        return {"error": f"Unknown series_id '{series_id}'. Use find_series to look it up."}
    meta = meta[0] 
    #grab all relevant statistics from the gold table, sorted by the "largest" period, which is the latest dates ie nov comes before october
    rows = _rows(
        spark,
        f"""
        SELECT period, value, n_obs, chg_abs, chg_pct, yoy_abs, yoy_pct,
               units, source_frequency, frequency
        FROM {catalog}.gold.metrics
        WHERE series_id = :series_id
        ORDER BY period DESC
        LIMIT {periods}
        """,
        {"series_id": series_id},
    )
    
    this_month = date.today().replace(day=1)
    out = []
    #takes all of the information in each row, labels it and formats it
      # Example:
    #   in:  {"period": date(2026, 10, 1), "value": 5.1271, "n_obs": 21,
    #         "chg_abs": 0.1342, "chg_pct": 2.69, "yoy_abs": 1.07, "yoy_pct": 26.32,
    #         "units": "Percent", "source_frequency": "D", "frequency": "M"}
    #   out: {"period": "2026-10-01",
    #         "period_label": "October 2026 (monthly average of 21 observations)",
    #         "value": "5.13%",
    #         "change_vs_prior_period": "+13 bps vs September 2026",
    #         "change_vs_year_ago": "+107 bps vs October 2025"}
    for r in rows:
        freq = r["frequency"]
        units = r["units"]
        step = _STEP_MONTHS.get(freq, 1)
        label = _period_label(r["period"], freq)

        if r["source_frequency"] in ("D", "W"):
            if r["period"] == this_month:
                label += f" (month to date, {r['n_obs']} observations so far)"
            else:
                label += f" (monthly average of {r['n_obs']} observations)"

        out.append({
            "period": r["period"].isoformat(),
            "period_label": label,
            "value": _fmt_value(r["value"], units),
            "change_vs_prior_period": _fmt_change(
                r["chg_abs"], r["chg_pct"], units,
                _period_label(_add_months(r["period"], -step), freq),
            ),
            "change_vs_year_ago": _fmt_change(
                r["yoy_abs"], r["yoy_pct"], units,
                _period_label(_add_months(r["period"], -12), freq),
            ),
        })

    notes = []
    if _is_percent(meta["units"]):
        notes.append("Units are Percent: describe changes in basis points (bps), not percent changes.")
    if "annual rate" in (meta["seasonal_adjustment"] or "").lower():
        notes.append("Values are at an annual rate: never sum periods together.")

    return {
        "series_id": series_id,
        "title": meta["title"],
        "units": meta["units"],
        "seasonal_adjustment": meta["seasonal_adjustment"],
        "last_updated": meta["last_updated"].isoformat() if meta["last_updated"] else None,
        "periods": out,  # newest first
        "notes": notes,
    }


GET_SERIES_SCHEMA = {
    "type": "function",
    "function": {
        "name": "get_series",
        "description": (
            "Get the latest periods of one tracked FRED series, newest first, with values and "
            "changes vs the prior period and vs a year ago already computed and formatted. "
            "Quote the value and change strings exactly; never recompute them. Always mention "
            "period_label so the reader knows which period a number refers to. Follow any notes."
        ),
        "parameters": {
            "type": "object",
            "properties": {
                "series_id": {
                    "type": "string",
                    "description": "Exact FRED series_id, e.g. 'DGS10'. Use find_series first if unsure.",
                },
                "periods": {
                    "type": "integer",
                    "description": "How many recent periods to return (1-24). Default 6.",
                    "minimum": 1,
                    "maximum": 24,
                },
            },
            "required": ["series_id"],
        },
    },
}