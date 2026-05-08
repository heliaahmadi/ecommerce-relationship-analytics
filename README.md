# E-Commerce Relationship Analytics with PySpark and Neo4j

## Overview

This project is a hands-on data engineering and graph analytics project built around an e-commerce transaction dataset.  
The goal is to transform raw transactional data into a graph model in Neo4j and use it to analyze customer-product relationships, purchase behavior, co-purchase patterns, and recommendation opportunities.

The project was created as a portfolio project to demonstrate practical skills in:

- PySpark data processing
- ETL pipeline design
- Graph data modeling
- Neo4j and Cypher queries
- Relationship analytics
- Data-driven recommendation logic

---

## Business Problem

E-commerce companies collect large volumes of transactional data, but raw order tables are not always easy to use for relationship-based insights.

This project answers questions such as:

- Which customers bought which products?
- Which products are often bought together?
- Which customers have similar purchasing behavior?
- Which products could be recommended based on co-purchase patterns?
- Which customers are high-value customers?

---

## Architecture

```text
Raw transaction data
        ↓
PySpark cleaning and transformation
        ↓
Processed entities and relationships
        ↓
Neo4j graph database
        ↓
Cypher queries and graph analytics
        ↓
Business insights and recommendations
```

---

## Data Model

The graph contains three main node types:

### Nodes

#### Customer
Represents a customer.

Example properties:

```text
customer_id
country
```

#### Product
Represents a product.

Example properties:

```text
product_id
description
```

#### Order
Represents an order or invoice.

Example properties:

```text
order_id
invoice_date
```

---

## Relationships

### `(:Customer)-[:PLACED]->(:Order)`

Represents that a customer placed an order.

### `(:Order)-[:CONTAINS]->(:Product)`

Represents that an order contains a product.

Example properties:

```text
quantity
unit_price
total_price
```

### `(:Customer)-[:BOUGHT]->(:Product)`

Represents that a customer bought a product at least once.

This relationship is deduplicated so that each customer-product pair appears only once.

### `(:Product)-[:BOUGHT_TOGETHER]->(:Product)`

Represents products that were bought together in the same order.

Example property:

```text
times_bought_together
```

---

## Project Structure

```text
ecommerce-relationship-analytics/
│
├── data/
│   ├── raw/
│   └── processed/
│
├── scripts/
│   ├── 01_read_and_clean.py
│   ├── 02_transform.py
│   ├── 03_build_entities.py
│   ├── 04_build_relationships.py
│   └── 05_load_to_neo4j.py
│
├── cypher/
│   ├── constraints.cypher
│   ├── top_connected_products.cypher
│   ├── customer_recommendations.cypher
│   └── high_value_customers.cypher
│
├── README.md
└── requirements.txt
```

---

## Pipeline Steps

### 1. Read and Clean Data

The raw e-commerce transaction data is loaded with PySpark.

Typical cleaning steps include:

- Remove rows with missing customer IDs
- Remove negative or zero quantities
- Remove invalid prices
- Standardize product descriptions
- Convert dates into timestamp format

Example:

```python
df = spark.read.csv("data/raw/online_retail.csv", header=True, inferSchema=True)

df_clean = df.filter(
    (col("CustomerID").isNotNull()) &
    (col("Quantity") > 0) &
    (col("UnitPrice") > 0)
)
```

---

### 2. Transform Data

The pipeline creates new analytical columns such as:

```text
total_price = quantity * unit_price
```

Example:

```python
df_transformed = df_clean.withColumn(
    "total_price",
    col("Quantity") * col("UnitPrice")
)
```

---

### 3. Build Entities

The following entity tables are created:

- Customers
- Products
- Orders

Example:

```python
customers = df.select(
    col("CustomerID").cast("string").alias("customer_id"),
    col("Country").alias("country")
).dropDuplicates()
```

---

### 4. Build Relationships

The pipeline creates graph relationships such as:

- Customer placed order
- Order contains product
- Customer bought product
- Product bought together with product

Example:

```python
customer_bought_product = df.select(
    col("CustomerID").cast("string").alias("customer_id"),
    col("StockCode").cast("string").alias("product_id")
).dropDuplicates()
```

---

### 5. Load Data into Neo4j

Processed nodes and relationships are inserted into Neo4j using the Neo4j Python driver.

The loader uses batching to avoid inserting all rows at once.

Example:

```python
def run_query(query, rows, batch_size=1000):
    with driver.session() as session:
        for i in range(0, len(rows), batch_size):
            batch = rows[i:i + batch_size]
            session.run(query, rows=batch)
```

---

## Example Cypher Queries

### Show Customer → Order → Product Path

```cypher
MATCH (c:Customer)-[:PLACED]->(o:Order)-[:CONTAINS]->(p:Product)
RETURN c, o, p
LIMIT 20;
```

---

### Top Products Bought Together

```cypher
MATCH (p1:Product)-[r:BOUGHT_TOGETHER]->(p2:Product)
RETURN p1.product_id, p2.product_id, r.times_bought_together
ORDER BY r.times_bought_together DESC
LIMIT 20;
```

---

### Graph View of Co-Purchase Relationships

```cypher
MATCH (p1:Product)-[r:BOUGHT_TOGETHER]->(p2:Product)
WHERE r.times_bought_together > 500
RETURN p1, r, p2
LIMIT 20;
```

---

### High-Value Customers

```cypher
MATCH (c:Customer)-[:PLACED]->(o:Order)-[r:CONTAINS]->(p:Product)
RETURN c.customer_id, SUM(r.total_price) AS total_spent
ORDER BY total_spent DESC
LIMIT 20;
```

---

### Simple Recommendation Logic

```cypher
MATCH (c:Customer)-[:BOUGHT]->(p1:Product)-[:BOUGHT_TOGETHER]->(p2:Product)
WHERE NOT (c)-[:BOUGHT]->(p2)
RETURN c.customer_id, p2.product_id, COUNT(*) AS recommendation_score
ORDER BY recommendation_score DESC
LIMIT 20;
```

---

## Key Learnings

Through this project, I practiced:

- Building an end-to-end data pipeline
- Cleaning and transforming data with PySpark
- Designing graph nodes and relationships
- Understanding when to deduplicate relationships
- Loading data into Neo4j in batches
- Writing Cypher queries for business insights
- Translating technical results into business value

---

## Relevance to GenAI and Consulting

This project is relevant to GenAI consulting because knowledge graphs can support:

- Retrieval-Augmented Generation (RAG)
- Context-aware recommendations
- Customer behavior analysis
- Structured reasoning over business entities
- Better explainability for AI-driven insights

A possible extension would be to connect the Neo4j graph with an LLM-based assistant that answers business questions such as:

```text
Which products should we recommend to customer X?
Why are these products related?
Which customer segments show similar purchasing behavior?
```

---

## Possible Future Improvements

- Add graph-based customer segmentation
- Integrate an LLM chatbot using the Neo4j graph as context
- Add LangChain or LangGraph workflow
- Deploy the pipeline on Databricks
- Store processed data in Delta Lake
- Add automated data quality checks
- Add dashboard visualizations

---

## Technologies Used

- Python
- PySpark
- Neo4j
- Cypher
- Pandas
- Git
- Data Engineering
- Graph Analytics

---

## How to Run

### 1. Clone the repository

```bash
git clone https://github.com/YOUR_USERNAME/ecommerce-relationship-analytics.git
cd ecommerce-relationship-analytics
```

### 2. Create a virtual environment

```bash
python -m venv .venv
source .venv/bin/activate
```

### 3. Install dependencies

```bash
pip install -r requirements.txt
```

### 4. Start Neo4j

Start a local Neo4j instance using Neo4j Desktop or Docker.

### 5. Run the pipeline

```bash
python scripts/01_read_and_clean.py
python scripts/02_transform.py
python scripts/03_build_entities.py
python scripts/04_build_relationships.py
python scripts/05_load_to_neo4j.py
```

### 6. Run Cypher queries

Open Neo4j Browser and run the example queries from the `cypher/` folder.

---

## Notes

This is a portfolio project built for learning and demonstration purposes.  
The dataset is based on e-commerce transactions and does not contain private company data.
