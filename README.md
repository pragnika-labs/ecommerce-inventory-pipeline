![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)

# E-Commerce Inventory & Sales Analytics Pipeline

## Business Problem
E-commerce businesses lose revenue when products run out of stock and there is no system in place to detect it early enough. This project builds an automated data pipeline that simulates 30 days of sales across 20 products and 6 cities, stores clean data in a SQL database, runs reorder alerts every 5 days, and analyses stockout impact to support restocking decisions.

**All data in this project is simulated.** The results show how the method works. They do not describe a real company.

## How the Pipeline Works
```text
generate_data.py -> today.csv -> etl_pipeline.py -> sales.db
|
analysis_report.py (every 5 days)
|
insights.ipynb (manual)
```

1. `generate_data.py` checks the database for the last recorded day and generates that day's orders with realistic messy customer data.
2. Saves to `today.csv` - a temporary handoff file.
3. `etl_pipeline.py` reads `today.csv`, cleans all data quality issues, appends clean rows to `sales.db`, then deletes `today.csv`.
4. `scheduler.py` runs steps 1 to 3 for each simulated day (one day every 5 seconds), stops after Day 30, and triggers `analysis_report.py` every 5 days.
5. `analysis_report.py` runs reorder alerts, generates charts, and saves a text report automatically.
6. `insights.ipynb` is run manually by the analyst for deep-dive analysis, business interpretation, and actionable recommendations.

## Automated Alert System
The pipeline uses a two-level alert system:

- **WARNING** - stock is below 2 days of average demand (units ordered so far ÷ days so far × 2). There is still stock left to sell while reordering.
- **CRITICAL** - stock has already hit zero. Immediate reorder required.

The Day 15 report flagged Creatine Powder (2 units left) and Face Serum (22 units left) at WARNING. They ran out on Day 16 and Day 18. The Creatine Powder warning came only one day ahead because the report runs every 5 days. A daily check would warn earlier.

## Pipeline Log
`full_30_day_log.txt` contains a record of every pipeline run - date, day number, rows loaded, orders generated and revenue figures. This demonstrates the scheduler ran successfully for all 30 days.

## Key Findings
- Wireless Earbuds generated Rs. 5,82,735 in revenue but caused Rs. 8,53,212 in lost sales after going viral on Day 8 - stock depleted within 1 day of the spike.
- The first stockout (Wireless Earbuds, Day 9) was flagged in the Day 10 report.
- The Day 15 report warned about Creatine Powder and Face Serum before they ran out.
- Lost sales were 23.6% of potential revenue, and Wireless Earbuds caused 54% of the loss.
- Kolkata had the highest loss rate at 31%.
- Hyderabad brings 32.7% of revenue, the highest of the 6 cities.
- Electronics accounts for 51% of total revenue.
- UPI is the most used payment method at 41.2% of orders.
- 15 out of 20 products experienced stockouts by Day 30.
- Total revenue earned: Rs. 51,27,676.
- Total revenue lost  : Rs. 15,86,704.

## Recommendations
- Reorder when stock falls below 2 days of average demand, and check stock daily.
- Prioritise Hyderabad and Bengaluru for restocking - together they account for 59% of total revenue and have the highest lost revenue.
- Use the `rec_stock_30d` values from the notebook as a starting point for the next period's order quantities.
- Watch for sudden demand spikes. One viral product caused more than half of all lost revenue.

## Data Quality Issues Handled by ETL
| Issue | How it was fixed |
|---|---|
| Missing customer names | Filled with "Unknown" |
| Missing phone numbers | Filled with "Unknown" |
| Missing city values | Filled with "Unknown" |
| Wrong text casing | Fixed with `.str.title()` |
| Phone formatting (dashes, spaces) | Cleaned with `.str.replace()` |
| Repeated order IDs | First row kept with `drop_duplicates()` (66 of 1,300 rows removed) |
| Missing or wrong-length phones | Flagged in `phone_valid` column |
| No-space names (RaviSharma) | Standardised with regex |

## Known Limitations
- **Simulated data.** Patterns such as the Day 8 spike and the share of each city and payment method were built into the generator.
- **Repeated order IDs are not exact copies.** The generator sometimes gives a new order the previous order's ID, and that order also takes stock. When the ETL removes those 66 rows, the 227 units they took are not counted as sold, so lost sales are slightly overstated. If each repeat were an exact copy that took no stock, the loss would be 21.3% of potential revenue instead of 23.6%. The main findings stay the same: Wireless Earbuds still cause more than half of the loss, and Kolkata still has the highest loss rate.
- **No restocking.** Stock only goes down, so every product runs out eventually.
- **Alerts run every 5 days,** so a product can go from healthy to nearly empty between two reports.

## Tech Stack
- **Python** - core language
- **Pandas** - data cleaning and transformation
- **SQLite** - database storage
- **SQLAlchemy** - Python to SQL connection
- **Matplotlib + Seaborn** - charts and visualizations
- **Schedule** - data generation and ETL pipeline automation
- **Tableau Public** - interactive business dashboard

## Dashboard
Interactive Tableau Public dashboard showing 30-day sales trends, category performance, city demand, and stockout impact.

[View Live Dashboard](https://public.tableau.com/views/E-CommerceInventoryandSalesAnalyticsPipeline/E-CommerceSalesDashboard)

![Dashboard Preview](analysis/charts/E-Commerce_Sales_Dashboard.png)

## Project Structure
```text
ecommerce-inventory-pipeline/
├── analysis/
│   ├── auto_charts/
│   │   ├── day_05/
│   │   ├── day_10/
│   │   ├── day_15/
│   │   ├── day_20/
│   │   ├── day_25/
│   │   └── day_30/
│   ├── charts/
│   │   ├── payment_methods.png
│   │   ├── q1_capture_rate.png
│   │   ├── q2_stockout_timeline.png
│   │   ├── q3_city_impact.png
│   │   └── E-Commerce_Sales_Dashboard.png
│   ├── reports/
│   │   ├── report_day05.txt
│   │   ├── report_day10.txt
│   │   ├── report_day15.txt
│   │   ├── report_day20.txt
│   │   ├── report_day25.txt
│   │   └── report_day30.txt
│   └── insights.ipynb
├── data/
│   ├── generate_data.py
│   └── final_sales_data.csv   (created by the notebook, not in the repo)
├── database/
│   └── sales.db               (created by the pipeline, not in the repo)
├── pipeline/
│   ├── analysis_report.py
│   └── etl_pipeline.py
├── queries/
│   ├── city_demand.sql
│   ├── lost_revenue.sql
│   ├── reorder_alert.sql
│   ├── revenue_by_category.sql
│   └── top_products.sql
├── full_30_day_log.txt
├── .gitignore
├── .gitattributes
├── LICENSE
├── README.md
└── scheduler.py
```

## How to Run

### Install dependencies
```bash
pip install pandas numpy sqlalchemy matplotlib seaborn schedule jupyter
```

### Run the scheduler to simulate all 30 days with automated analysis
```bash
python scheduler.py
```
This takes a few minutes and stops by itself after Day 30. To start again from Day 1, delete `database/sales.db` first.

### Open deep-dive analysis notebook
```bash
jupyter notebook analysis/insights.ipynb
```
