# FRED Agent

LLM agent that answers questions about the US economy using a daily maintained ETL medallion pipeline

Built on Databricks (Free Edition) with Unity Catalog, Delta Lake, scheduled serverless jobs, Foundation Model APIs and AI/BI dashboards. The data is from the [FRED API](https://fred.stlouisfed.org/) (Federal Reserve Bank of St. Louis)

**Demo video:** coming soon · **Live dashboard:** [FRED Macro Monitor](https://dbc-2e253fd4-b7bd.cloud.databricks.com/dashboardsv3/01f1ec360c3a1324aa5bff0841fb628b/published?o=7474648701817785) · **Example notebook output:** [fred_agent_demo.ipynb](notebooks/fred_agent_demo.ipynb)

![FRED Macro Monitor dashboard](dashboard/dashimage.jpg)

The project has two parts:
1. **A daily ETL pipeline** that ingests FRED data into a bronze/silver/gold lakehouse with full revision history.
2. **An LLM agent** that answers questions by calling deterministic SQL tools over that data.

```mermaid
flowchart LR
    A[FRED API] -->|daily job| B[bronze]
    B --> C[silver]
    C --> D[gold.metrics]
    C --> E[agent tools]
    D --> E
    E --> F[LLM agent]
    D --> G[AI/BI dashboard]
```

---

## Part 1: The daily ETL pipeline

A scheduled serverless Databricks job (`notebooks/daily_job.ipynb`) re-runs the whole pipeline every day at 11am CST

### Pipeline Structure 

| Layer | Table(s) | What it holds |
|---|---|---|
| Bronze | `raw_observations`, `raw_series_metadata` | Direct data ingestion from the FRED API | 
| Silver | `series`, `observations` | Handle duplicates and any type eroors, with each value plus the date range it was official for |
| Gold | `metrics` | One generalized table: every series rolled to periods (daily → monthly average), with prior-period and year-over-year changes |
| Ops | `run_log`, `quarantine` | Run status, and rows that failed validation |
---

## Part 2: The agent and its deterministic tools

`src/agent/agent.py` runs a tool-calling loop with any Mosaic AI free datapoint 

### The core rule: the pipeline computes facts, the agent makes claims, with each function using pyspark to take queried data and turn it into something the LLM can understand 
### Tools

| Tool | Answers | Reads |
|---|---|---|
| `find_series` | "Which series is jobs / inflation?" | `silver.series` |
| `get_series` | "How has X been trending?" | `gold.metrics` |
| `as_of` | "What did we know on date X, and was it revised?" | `silver.observations`|
| `compare` | "How are X, Y and Z doing?" | reuses `get_series` |

Example: `as_of("GDPC1", "2026-11-01")` returns

```json
{
  "period_label": "Q3 2026",
  "value_then": "24,611.08 (Billions of Chained 2017 Dollars)",
  "value_now":  "24,665.20 (Billions of Chained 2017 Dollars)",
  "revision":   "revised +0.22% (+54.12)",
  "known_since": "2026-10-29"
}
```
### Try it

Open `notebooks/agent_demo.ipynb`, type a question in the widget, and run it. Each answer prints the tools it called, so you can see where every number came from.

---

## Tracked series

| ID | Series | Frequency |
|---|---|---|
| PAYEMS | Total nonfarm payrolls | Monthly |
| GDPC1 | Real GDP | Quarterly |
| RSAFS | Retail sales | Monthly |
| PCEPI | PCE price index | Monthly |
| DGS10 | 10-year Treasury yield | Daily |

## Repo layout

```
config/            series.yml (what to track), settings.yml (catalog, API, secrets)
src/ingestion/     FRED client (retries, backoff, rate limiting)
src/transforms/    bronze, silver_series, silver_observations, gold
src/quality/       data quality checks
src/ops/           run_log helpers, key redaction
src/agent/         tools.py (4 tools + schemas), agent.py (tool-calling loop)
notebooks/         daily_job (scheduled pipeline), agent_demo, sql_setup (DDL)
dashboard/         AI/BI dashboard definition (.lvdash.json)
```

## Running it

1. Create the tables: run `notebooks/sql_setup.sql`.
2. Store a FRED API key: `databricks secrets put-secret fred api_key`.
3. Clone this repo as a Databricks Git folder and schedule `notebooks/daily_job.ipynb` (serverless).
4. Open `notebooks/agent_demo.ipynb` and ask a question.
5. Optional: import `dashboard/*.lvdash.json` under Dashboards → Import.

---

## Limitations and next steps

1. **Only 5 series are tracked.** The pipeline and tools are fully data-driven and completely general, so expanding is just adding a series to `config/series.yml`. After that you can either rerun the job manually or the next daily run will handle it 
2. **Series lookup is keyword-based.** `find_series` matches on ID, title and notes with `ILIKE`, which works for 5 series but won't scale to hundreds. My goal is to add a Databricks Vector Search index over series descriptions to support hundreds of series 
3. **BI is Databricks-only.** The gold layer feeds a built-in AI/BI dashboard. Next step: connect Tableau or Power BI to `gold.metrics` through the Databricks SQL connector.
