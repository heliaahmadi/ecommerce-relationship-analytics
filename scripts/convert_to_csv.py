import pandas as pd
import openpyxl

df = pd.read_excel("data/raw/Online Retail.xlsx")

df.to_csv("data/raw/online_retail.csv", index=False)

print("Converted to CSV successfully")
