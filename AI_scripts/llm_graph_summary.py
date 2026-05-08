from pyspark.sql import SparkSession
from pyspark.sql.functions import desc
import os
import json

# -----------------------------
# 0. SETTINGS
# -----------------------------
USE_FAKE = True   #  True (demo) / False (real LLM)

# -----------------------------
# 1. SPARK SESSION
# -----------------------------
spark = SparkSession.builder \
    .appName("LLM Graph Summary") \
    .getOrCreate()

# -----------------------------
# 2. CONFIG
# -----------------------------
INPUT_PATH = "data/processed/co_purchase"

# -----------------------------
# 3. LOAD DATA (SPARK)
# -----------------------------
df = spark.read.option("header", True).csv(INPUT_PATH)

print("Columns:", df.columns)
df.show(5)

# -----------------------------
# 4. DETECT COLUMNS
# -----------------------------
possible = [
    ("product_1", "product_2", "times_bought_together"),
    ("StockCode_1", "StockCode_2", "times_bought_together"),
    ("productA", "productB", "count"),
]

p1 = p2 = count_col = None

for a, b, c in possible:
    if a in df.columns and b in df.columns and c in df.columns:
        p1, p2, count_col = a, b, c
        break

if p1 is None:
    raise ValueError(f"Columns not found! Available: {df.columns}")

# -----------------------------
# 5. GET TOP RELATIONS
# -----------------------------
df_top = df.orderBy(desc(count_col)).limit(10)
rows = df_top.collect()

# -----------------------------
# 6. BUILD TEXT FOR LLM
# -----------------------------
text = ""
top_pairs_list = []

for row in rows:
    sentence = f"{row[p1]} and {row[p2]} were bought together {row[count_col]} times."
    text += sentence + "\n"

    top_pairs_list.append({
        "product_1": row[p1],
        "product_2": row[p2],
        "count": row[count_col]
    })

print("\n=== INPUT TO LLM ===\n")
print(text)

# -----------------------------
# 7. LLM (FAKE OR REAL)
# -----------------------------
if USE_FAKE:
    llm_output = """
- Strong co-purchase patterns exist between several product pairs.
- Some products appear frequently, acting as central nodes in the network.
- These relationships can be leveraged for recommendations.

Business use cases:
- Product bundling
- Recommendation system improvement
"""
    print("\n=== LLM OUTPUT (SIMULATED) ===\n")
    print(llm_output)

else:
    from openai import OpenAI

    api_key = os.getenv("OPENAI_API_KEY")
    if not api_key:
        raise ValueError("Set OPENAI_API_KEY first")

    client = OpenAI(api_key=api_key)

    prompt = f"""
You are a business analyst.

Summarize these e-commerce graph insights in 3 bullet points.
Then suggest 2 business use cases.

Insights:
{text}
"""

    response = client.chat.completions.create(
        model="gpt-4o-mini",
        messages=[{"role": "user", "content": prompt}],
        temperature=0.3,
    )

    llm_output = response.choices[0].message.content

    print("\n=== LLM OUTPUT (REAL) ===\n")
    print(llm_output)

# -----------------------------
# 8. SAVE OUTPUT (TXT)
# -----------------------------
output_text = f"""
=== GRAPH OUTPUT ===

{text}

=== LLM OUTPUT ===

{llm_output}
"""

with open("graph_summary.txt", "w") as f:
    f.write(output_text)

print("\n Saved to graph_summary.txt")

# -----------------------------
# 9. SAVE OUTPUT (JSON)
# -----------------------------
output_json = {
    "top_pairs": top_pairs_list,
    "summary": llm_output,
    "use_cases": [
        "Product bundling",
        "Recommendation system"
    ]
}

with open("graph_summary.json", "w") as f:
    json.dump(output_json, f, indent=2)

print(" Saved to graph_summary.json")

# -----------------------------
# 10. STOP SPARK
# -----------------------------
spark.stop()
