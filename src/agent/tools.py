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
    #full date label 
    if frequency in ("D", "W"):
        return f"{period:%B} {period.day}, {period.year}"  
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

#checks an old value with a current value and describes it as a string
def _fmt_revision(then: float | None, now: float | None, units: str) -> str:
    if then is None or now is None:
        return "n/a (value missing in one vintage)"
    diff = now - then
    if abs(diff) < 1e-9:
        return "unrevised"
    if _is_percent(units):
        if abs(diff * 100) < 0.5:          # would print as +0 bps
            return "negligible revision (<1 bp)"
        return f"revised {diff * 100:+.0f} bps"
    if abs(diff) < 0.005:                  # would print as +0.00
        return "negligible revision (<0.01)"
    return f"revised {(now / then - 1) * 100:+.2f}% ({diff:+,.2f})"

_STEP_MONTHS = {"M": 1, "Q": 3, "A": 12}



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


# what was known about a series on a past date, vs what we know now 
def as_of(spark: SparkSession, catalog: str, series_id: str, as_of_date: str, periods: int = 4) -> dict:
    series_id = series_id.strip().upper()
    periods = max(1, min(int(periods), 12))
     
    try:
        as_of_d = date.fromisoformat(as_of_date.strip())
    except (ValueError, AttributeError):
        return {"error": f"as_of_date must be YYYY-MM-DD, got '{as_of_date}'."}
    if as_of_d > date.today():
        return {"error": "as_of_date is in the future. Use get_series for current values."} 
    #pulling all of the data for the silver seried table 
    meta = _rows(
        spark,
        f"SELECT title, units, frequency FROM {catalog}.silver.series WHERE series_id = :series_id",
        {"series_id": series_id},
    )
    if not meta: #if theres no data then we are cooked 
        return {"error": f"Unknown series_id '{series_id}'. Use find_series to look it up."}
    meta = meta[0]
    units, freq = meta["units"], meta["frequency"]

    params = {"series_id": series_id, "as_of": as_of_d.isoformat()}

    # we try to pull all of the observation data from the decided interval by periods, which is created as a named common table expression
    #Then, we query our known_then cte, and then create a table that is a left join of the siver obeservations table, sorted by desc
    #this creates a row of comparisions of current to all of the previous values 
    rows = _rows(
        spark,
        f"""
        WITH known_then AS (
          SELECT date, value AS value_then, realtime_start AS known_since
          FROM {catalog}.silver.observations
          WHERE series_id = :series_id
            AND realtime_start <= CAST(:as_of AS DATE)
            AND realtime_end   >= CAST(:as_of AS DATE)
          ORDER BY date DESC
          LIMIT {periods}
        )
        SELECT k.date, k.value_then, k.known_since, c.value AS value_now 
        FROM known_then AS k
        LEFT JOIN {catalog}.silver.observations AS c
          ON  c.series_id = :series_id
          AND c.date      = k.date
          AND c.is_current
        ORDER BY k.date DESC
        """,
        params,
    )
    if not rows:
        return {"error": f"No {series_id} data was known as of {as_of_d}. Its history may start later."}

    #first part, we take the largest case where is_curr is true and value isint null, and we return it as latest_now 
    #second is the case from before where is_current is false (old data) so, it's checking if the there exists older entries ie viatages
    summary = _rows(
        spark,
        f"""
        SELECT MAX(CASE WHEN is_current AND value IS NOT NULL THEN date END) AS latest_now, 
               bool_or(NOT is_current)                                       AS has_vintages
        FROM {catalog}.silver.observations
        WHERE series_id = :series_id
        """,
        {"series_id": series_id},
    )[0]
    
    #turn all of this into python rows
    out = []
    for r in rows:
        out.append({
            "period": r["date"].isoformat(),
            "period_label": _period_label(r["date"], freq),
            "value_then": _fmt_value(r["value_then"], units) if r["value_then"] is not None else "missing in that vintage",
            "value_now": _fmt_value(r["value_now"], units) if r["value_now"] is not None else "missing now",
            "revision": _fmt_revision(r["value_then"], r["value_now"], units),
            "known_since": r["known_since"].isoformat(),
        })

    latest_then = rows[0]["date"]
    latest_now = summary["latest_now"]
    released_since = None
    if latest_now and latest_now > latest_then:
        released_since = (
            f"As of {as_of_d} the latest period was {_period_label(latest_then, freq)}; "
            f"data through {_period_label(latest_now, freq)} has been released since."
        )

    notes = []
    if not summary["has_vintages"]:
        notes.append(
            "Vintage history is not tracked for this series: value_then is today's value for "
            "dates up to as_of_date, so revisions cannot be detected."
        )
    if _is_percent(units):
        notes.append("Units are Percent: describe revisions in basis points (bps).")

    return {
        "series_id": series_id,
        "title": meta["title"],
        "units": units,
        "as_of_date": as_of_d.isoformat(),
        "released_since": released_since,
        "periods": out,  # newest first, as known on as_of_date
        "notes": notes,
    }


AS_OF_SCHEMA = {
    "type": "function",
    "function": {
        "name": "as_of",
        "description": (
            "Show what was known about a series on a past date (its vintage) versus today's "
            "values, with revisions already computed. Use for questions like 'what did we think "
            "Q3 GDP was on Nov 1?' or 'has this been revised?'. Quote value and revision strings "
            "exactly; mention released_since if present. Follow any notes."
        ),
        "parameters": {
            "type": "object",
            "properties": {
                "series_id": {"type": "string", "description": "Exact FRED series_id, e.g. 'GDPC1'."},
                "as_of_date": {"type": "string", "description": "Past date in YYYY-MM-DD format."},
                "periods": {
                    "type": "integer",
                    "description": "How many of the latest periods known on that date (1-12). Default 4.",
                    "minimum": 1,
                    "maximum": 12,
                },
            },
            "required": ["series_id", "as_of_date"],
        },
    },
}


# compares multiple series
def compare(spark: SparkSession, catalog: str, series_ids: list[str]) -> dict:
    if not isinstance(series_ids, list):
        return {"error": "series_ids must be a list, e.g. ['PAYEMS', 'PCEPI']."}

    # clean and aviod duplicate series 
    ids = list(dict.fromkeys(
        s.strip().upper() for s in series_ids if isinstance(s, str) and s.strip()
    ))
    if not 2 <= len(ids) <= 5:
        return {"error": f"Provide 2-5 distinct series_ids, got {len(ids)}."}

    snapshot, errors, notes = [], [], []
    for sid in ids:
        #grab each series information over a given period 
        r = get_series(spark, catalog, sid, periods=1)
        if "error" in r:
            errors.append(r["error"])
            continue
        #if there is no period category, there is no gold data 
        if not r["periods"]:
            errors.append(f"No data in gold for {sid}.")
            continue
        #grab the most recent period, and add it to the snapshot 
        latest = r["periods"][0]
        snapshot.append({
            "series_id": sid,
            "title": r["title"],
            "units": r["units"],
            "latest_period": latest["period_label"],
            "value": latest["value"],
            "change_vs_prior_period": latest["change_vs_prior_period"],
            "change_vs_year_ago": latest["change_vs_year_ago"],
        })
        notes.extend(f"{sid}: {n}" for n in r["notes"])   # keep notes 
        #if latest periods differ, theres a mismatch within the set 
    if len({s["latest_period"] for s in snapshot}) > 1:
        notes.append(
            "Latest periods differ across series (different release schedules). "
            "State each series' own period; don't describe them as the same month."
        )
        #same w units
    if len({s["units"] for s in snapshot}) > 1:
        notes.append("Units differ: compare directions and % / bps changes, not raw levels.")
    #final result
    result = {"series": snapshot, "notes": notes}
    if errors:
        result["errors"] = errors
    return result


COMPARE_SCHEMA = {
    "type": "function",
    "function": {
        "name": "compare",
        "description": (
            "Latest value and changes for 2-5 tracked series side by side. Use for overview "
            "questions like 'how are jobs, inflation and rates doing?'. Each series reports its "
            "own latest period; quote strings exactly and follow all notes."
        ),
        "parameters": {
            "type": "object",
            "properties": {
                "series_ids": {
                    "type": "array",
                    "items": {"type": "string"},
                    "minItems": 2,
                    "maxItems": 5,
                    "description": "Exact FRED series_ids, e.g. ['PAYEMS', 'PCEPI', 'DGS10'].",
                }
            },
            "required": ["series_ids"],
        },
    },
}







