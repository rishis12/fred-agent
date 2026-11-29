import json
from datetime import date

from pyspark.sql import SparkSession

from src.agent import tools
#feel free to change this to whatever model u want to use. 
# see https://docs.databricks.com/aws/en/machine-learning/foundation-model-apis/supported-models for supported models 
DEFAULT_MODEL = "databricks-gpt-oss-120b"
MAX_STEPS = 6

#description of all tools contained in tools.py
TOOL_SCHEMAS = [
    tools.FIND_SERIES_SCHEMA,
    tools.GET_SERIES_SCHEMA,
    tools.AS_OF_SCHEMA,
    tools.COMPARE_SCHEMA,
]

#dictionary that maps functions to their implementation as tools.py 
TOOL_FUNCTIONS = {
    "find_series": tools.find_series,
    "get_series": tools.get_series,
    "as_of": tools.as_of,
    "compare": tools.compare,
}

SYSTEM_PROMPT = """You are a macroeconomic data assistant answering questions about US economic data from FRED.
Today's date is {today}.

Rules:
- Only state numbers that come from tool results. Never calculate, round, or estimate numbers yourself.
- Quote value, change and revision strings exactly as the tools return them.
- Always name the period a number refers to (use period_label). Different series have different latest periods.
- Follow every note a tool returns.
- Units matter: "Thousands of Persons" means a change of +165.00 is +165,000 people.
- GDPC1 change_vs_prior_period is quarter-over-quarter and NOT annualized; call it "quarter-over-quarter".
- If a tool returns an error, fix the call (e.g. use find_series) or say you could not find the data.
- If the tracked series can't answer the question, say so plainly. Don't guess.
- Be concise: a few sentences or short bullets."""

#parse the content into readable string
def _text(content) -> str:
    if content is None:
        return ""
    if isinstance(content, str):
        return content
    parts = []
    for block in content:
        btype = block.get("type") if isinstance(block, dict) else getattr(block, "type", None)
        if btype == "text":
            parts.append(block.get("text", "") if isinstance(block, dict) else getattr(block, "text", ""))
    return "".join(parts)

#code to run our tools from tools.py
def _run_tool(spark: SparkSession, catalog: str, name: str, raw_args: str) -> dict:
    func = TOOL_FUNCTIONS.get(name)
    if func is None:
        return {"error": f"Unknown tool '{name}'. Available: {sorted(TOOL_FUNCTIONS)}."}
    try:
        args = json.loads(raw_args or "{}")
    except json.JSONDecodeError:
        return {"error": f"Arguments for {name} were not valid JSON: {raw_args!r}"}
    try:
        return func(spark, catalog, **args)
    except TypeError as e:          # wrong/missing argument names
        return {"error": f"Bad arguments for {name}: {e}"}
    except Exception as e:          # SQL or other failure: report, don't crash the loop
        return {"error": f"{name} failed: {type(e).__name__}: {str(e).splitlines()[0][:300]}"}

#function that we will call to ask the model a query 
def ask(
    spark: SparkSession,
    catalog: str,
    question: str,
    client=None,
    model: str = DEFAULT_MODEL,
    max_steps: int = MAX_STEPS,
    verbose: bool = False,
) -> dict:
    #initialize databricks cliend 
    if client is None:
        from databricks_openai import DatabricksOpenAI
        client = DatabricksOpenAI()

    messages = [
        {"role": "system", "content": SYSTEM_PROMPT.format(today=date.today().isoformat())},
        {"role": "user", "content": question},
    ]
    trace = []
    #do necessary model calls 
    for step in range(max_steps):
        response = client.chat.completions.create(
            model=model,
            messages=messages,
            tools=TOOL_SCHEMAS,
            temperature=0,   # as deterministic as possible
        )
        msg = response.choices[0].message

        # if there is no tool call we return answer and increment the steps
        if not msg.tool_calls:
            return {"answer": _text(msg.content), "trace": trace, "steps": step + 1}

        # record the LLM's tool request, then answer each call with a tool message
        messages.append({
            "role": "assistant",
            "content": _text(msg.content),
            "tool_calls": [
                {
                    "id": tc.id,
                    "type": "function",
                    "function": {"name": tc.function.name, "arguments": tc.function.arguments},
                }
                for tc in msg.tool_calls
            ],
        })  #run the code and add it to the trase 
        for tc in msg.tool_calls:
            result = _run_tool(spark, catalog, tc.function.name, tc.function.arguments)
            trace.append({"tool": tc.function.name, "args": tc.function.arguments,
                          "error": result.get("error")})
            if verbose: # print out as much as possible 
                print(f"[step {step + 1}] {tc.function.name}({tc.function.arguments})"
                      + (f" -> ERROR {result['error']}" if "error" in result else ""))
            messages.append({
                "role": "tool",
                "tool_call_id": tc.id,
                "content": json.dumps(result, default=str),
            })

    return {
        "answer": f"Stopped after {max_steps} steps without a final answer.",
        "trace": trace,
        "steps": max_steps,
    }