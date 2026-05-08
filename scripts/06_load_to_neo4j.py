import os
import glob
import pandas as pd
from neo4j import GraphDatabase

NEO4J_URI = "bolt://localhost:7687"
NEO4J_USER = "neo4j"
NEO4J_PASSWORD = "password123"


def read_spark_csv_folder(folder_path: str) -> pd.DataFrame:
    files = glob.glob(os.path.join(folder_path, "part-*.csv"))
    if not files:
        raise FileNotFoundError(f"No Spark CSV part files found in {folder_path}")
    return pd.concat((pd.read_csv(f) for f in files), ignore_index=True)


driver = GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASSWORD))


def run_query(query: str, rows: list[dict], batch_size: int = 1000):
    with driver.session() as session:
        for i in range(0, len(rows), batch_size):
            batch = rows[i:i + batch_size]
            session.run(query, rows=batch)
            print(f"Loaded batch {i + 1} to {i + len(batch)}")


customers = read_spark_csv_folder("data/processed/customers")
products = read_spark_csv_folder("data/processed/products")
orders = read_spark_csv_folder("data/processed/orders")
customer_bought_product = read_spark_csv_folder("data/processed/customer_bought_product")
customer_placed_order = read_spark_csv_folder("data/processed/customer_placed_order")
order_contains_product = read_spark_csv_folder("data/processed/order_contains_product")
co_purchase = read_spark_csv_folder("data/processed/co_purchase")

customers_data = customers.to_dict("records")
products_data = products.to_dict("records")
orders_data = orders.to_dict("records")
customer_bought_product_data = customer_bought_product.to_dict("records")
customer_placed_order_data = customer_placed_order.to_dict("records")
order_contains_product_data = order_contains_product.to_dict("records")
co_purchase_data = co_purchase.to_dict("records")

customer_query = """
UNWIND $rows AS row
MERGE (c:Customer {customer_id: row.customer_id})
SET c.country = row.country
"""

product_query = """
UNWIND $rows AS row
MERGE (p:Product {product_id: row.product_id})
SET p.description = row.description
"""

order_query = """
UNWIND $rows AS row
MERGE (o:Order {order_id: row.order_id})
SET o.invoice_date = toString(row.invoice_date)
"""

placed_query = """
UNWIND $rows AS row
MATCH (c:Customer {customer_id: row.customer_id})
MATCH (o:Order {order_id: row.order_id})
MERGE (c)-[:PLACED]->(o)
"""

bought_query = """
UNWIND $rows AS row
MATCH (c:Customer {customer_id: row.customer_id})
MATCH (p:Product {product_id: row.product_id})
MERGE (c)-[:BOUGHT]->(p)
"""

contains_query = """
UNWIND $rows AS row
MATCH (o:Order {order_id: row.order_id})
MATCH (p:Product {product_id: row.product_id})
MERGE (o)-[r:CONTAINS]->(p)
SET r.quantity = toInteger(row.quantity),
    r.unit_price = toFloat(row.unit_price),
    r.total_price = toFloat(row.total_price)
"""

co_purchase_query = """
UNWIND $rows AS row
MATCH (p1:Product {product_id: row.product_1})
MATCH (p2:Product {product_id: row.product_2})
MERGE (p1)-[r:BOUGHT_TOGETHER]->(p2)
SET r.times_bought_together = toInteger(row.times_bought_together)
"""

run_query(customer_query, customers_data)
run_query(product_query, products_data)
run_query(order_query, orders_data)
run_query(placed_query, customer_placed_order_data)
run_query(bought_query, customer_bought_product_data)
run_query(contains_query, order_contains_product_data)
run_query(co_purchase_query, co_purchase_data, batch_size=500)

driver.close()

print("Data loaded into Neo4j successfully.")
