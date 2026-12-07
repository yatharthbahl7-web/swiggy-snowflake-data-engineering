# Swiggy Order Analytics on Snowflake

A SQL data engineering portfolio project that turns initial and incremental food-order CSVs into a Snowflake warehouse. It tracks daily sales, restaurant and city performance, menu demand, and customer order activity.

The pipeline stages CSVs in Snowflake, cleans and merges incoming records, preserves dimension history with SCD Type 2, and builds an order-item fact table. Five analytical views expose reporting metrics, and reconciliation queries verify that the warehouse preserves source line counts and amounts.


## Architecture

```mermaid
flowchart LR
    CSV[Small initial and delta CSVs] --> Files[Internal stage and CSV file format]
    Files -->|COPY INTO| Raw[STAGE_SCH raw tables and file metadata]
    Raw -->|Append-only streams and MERGE| Clean[CLEAN_SCH typed tables]
    Clean -->|Dimension CDC| Dims[CONSUMPTION_SCH dimensions]
    Clean -->|Orders and Order Item standard streams| Fact[CONSUMPTION_SCH ORDER_ITEM_FACT]
    Dims -->|Dimension key lookups| Fact
    Fact --> Views[Five analytical views]
    Dims --> Views
    Fact --> Checks[Reconciliation and integrity checks]
    Clean --> Checks
```

- **Stage** loads CSVs from `STAGE_SCH.CSV_STG` and retains file lineage metadata. Append-only streams capture new raw rows from the initial and delta files.
- **Clean** casts source fields and uses `MERGE` to maintain typed entity tables. Standard streams on Clean tables capture changes for downstream processing.
- **Consumption** maintains SCD Type 2 history for location, restaurant, customer, and menu. A recursive CTE builds the date dimension. The line-grain fact joins these five dimensions.
- **Common** contains the metadata tag used in the existing setup scripts.

## Star schema

```mermaid
erDiagram
    RESTAURANT_LOCATION_DIM o|--o{ ORDER_ITEM_FACT : restaurant_location_hk
    RESTAURANT_DIM o|--o{ ORDER_ITEM_FACT : restaurant_hk
    CUSTOMER_DIM o|--o{ ORDER_ITEM_FACT : customer_hk
    MENU_DIM o|--o{ ORDER_ITEM_FACT : menu_dim_hk
    DATE_DIM o|--o{ ORDER_ITEM_FACT : date_dim_hk
    ORDER_ITEM_FACT {
        number order_id PK
        number order_item_id PK
        number restaurant_location_hk FK
        number restaurant_hk FK
        number customer_hk FK
        number menu_dim_hk FK
        number date_dim_hk FK
        number quantity
        number transaction_price
        number subtotal
        string order_status
        string payment_method
    }
```

`ORDER_ITEM_FACT` stores one row per `(ORDER_ID, ORDER_ITEM_ID)`. It takes price, quantity, and subtotal from Clean Order Item and status and payment method from Clean Orders. A menu must belong to the order's restaurant to resolve a menu key. Left joins retain every Clean item, including items without a matching order or dimension. Unresolved keys stay NULL and appear in the validation output.

The fact loader combines affected order IDs from both Clean streams with `UNION`, then reads current Clean rows for those IDs. A change in either stream can therefore refresh every affected line. The same `MERGE` inserts new lines, updates changed values, and removes fact lines when their Clean item is removed. An empty fact bootstraps from the full Clean item table even with empty streams. Committing the `MERGE` advances both stream offsets.

The loader resolves each processed line against the current SCD Type 2 versions at load time. Existing fact rows retain their keys until reprocessed. A dimension-only correction can be applied using the full refresh switch in the fact script, which reconciles rows with an in-place `MERGE`.

## Analytical views

| View in `CONSUMPTION_SCH` | Grouping |
| --- | --- |
| `DAILY_SALES_V` | Calendar date |
| `RESTAURANT_PERFORMANCE_V` | Restaurant ID and current name |
| `CITY_PERFORMANCE_V` | City and state |
| `MENU_ITEM_PERFORMANCE_V` | Restaurant and menu ID with current item name |
| `CUSTOMER_ORDER_SUMMARY_V` | Pseudonymous reporting key across customer versions |

Order counts use distinct order IDs and quantities sum across all lines. Realized revenue sums **Delivered** line subtotals. Average order value divides that revenue by the distinct delivered orders in the same group. For a menu group, this is its delivered line revenue per delivered order containing the item. A group without delivered orders has NULL average order value. Unresolved dimensions form NULL groups. The customer summary exposes no names, emails, phone numbers, or raw customer IDs. Its deterministic reporting key is a pseudonym and should be treated accordingly.

## Repository and execution

| File | Purpose |
| --- | --- |
| `01_environment_setup.sql` | Database, schemas, stage, file format, and tag setup |
| `03_location_dimension.sql`, `04_Restraunt_Dimension.sql`, `05_customer_dimension.sql`, `06_Menu_dimension.sql` | Location, restaurant, customer, and menu ingestion, Clean merges, and SCD Type 2 processing |
| `07_orders.sql`, `08_order_item.sql` | Orders and Order Item ingestion and Clean merges |
| `10_Date_dimension.sql` | Recursive date dimension |
| `upload_sample.sql` | Editable Snowflake PUT examples for the initial stage layout |
| `10_order_item_fact.sql` | Initial and incremental fact loads |
| `11_analytical_views.sql` | Live status inspection and five reporting views |
| `12_final_validations.sql` | Counts, totals, key and reference checks, and CDC reconciliation |

### Run on a fresh Snowflake environment

1. Configure a Snowflake client connection with access to a sandbox database and warehouse. The scripts use `SYSADMIN`, `COMPUTE_WH`, and `SWIGGY_DB`. Adjust those names for your environment. The CLI examples assume a locally configured connection named `swiggy`.
2. Run `01_environment_setup.sql` to create the schemas, internal stage, and CSV format. The setup and some dimensions use an object tag, which requires an edition and role that support tagging. For a sandbox without tagging support, omit the tag definition and assignments.
3. Obtain the small tutorial CSVs through the credited project, subject to its terms, or supply compatible synthetic CSVs. The source CSVs are external inputs. Use `upload_sample.sql` to see the initial stage paths. Replace its placeholder local paths and run it from a Snowflake client with access to the files.
4. Run the initial sections of the entity scripts in order from `03_location_dimension.sql` through `08_order_item.sql`, then build the date dimension with `10_Date_dimension.sql`. For delta batches, stage files under the paths used by the corresponding `COPY INTO` sections and apply the batches in chronological order. For Restaurant, run the delta COPY and both MERGEs for `day-01-insert-restaurant-delhi+NCR.csv`, then repeat for `day-02-upsert-restaurant-delhi+NCR.csv`. Use only the small dataset for the reference checks below.
5. Build the fact table and views, then run the validation queries.


```powershell
snow sql -c swiggy -f 10_order_item_fact.sql
snow sql -c swiggy -f 11_analytical_views.sql
snow sql -c swiggy -f 12_final_validations.sql
```

In VS Code, open and execute each file in the same order using the configured Snowflake connection. For subsequent batches, complete Clean and dimension updates, then run the fact and validation scripts. Run a single fact loader at a time. For a reprocess after dimension corrections, change `SET SWIGGY_FACT_FULL_REFRESH = FALSE` to `TRUE` for that run.

## Data quality and replay checks

1. Check raw, Clean, and fact counts. The small raw Order Item batch contains 39 lines. Fact and Clean should have the same count.
2. Compare Clean and fact subtotals across all lines, including non-delivered orders.
3. Confirm the grain query returns zero duplicates. The loader also checks source and current dimension join keys before merging.
4. Investigate NULL references with the line-level diagnostics. Non-NULL dimension keys should have zero dangling references.
5. Check pending changes before and after an incremental load. Pause upstream writes for the replay, rerun the fact script, and confirm zero inserted, updated, or deleted rows in the MERGE result. The validation script should then show empty streams and zero line-level differences.

## Verified on the small dataset

The live Snowflake run reconciled 39 raw, 39 Clean, and 39 fact lines with no grain duplicates or line-level transaction differences. Clean and fact subtotals both totaled 18,914.00. Each of the five views totaled 9,472.00 in realized revenue. The first MERGE consumed 16 Orders and 39 Order Item stream rows, and a replay with empty streams inserted, updated, and deleted zero fact rows.

The day-one Restaurant stage file had been skipped. Processing its three rows populated restaurant IDs 6, 7, and 8. Fact reprocessing filled restaurant and location keys on 10 lines. No non-NULL dimension keys were dangling. Eleven lines still have unresolved references. Item 39 refers to order 17, which is absent from the small Orders data. Items 4 and 30 through 38 reference menus belonging to a different restaurant. These lines retain their source amounts with NULL keys for the unresolved dimensions.

An isolated Snowflake fixture verified empty-stream bootstrap, order-only and item-only updates, unmatched lines, late-arriving orders, item deletes, no-change replay, and dimension-only full reprocessing.

## Scope and learning outcomes

This project demonstrates file lineage, layered transformations, stream offsets, SCD Type 2 maintenance, fact grain, and revenue reconciliation. It uses a simplified five-dimension star at order-item grain. Delivery, delivery agents, customer addresses, and the dashboard are outside the project scope. Dimension lookups use load-time current versions, so this model does not reconstruct order-time dimension history. Orders with zero lines are outside the view grain. Batch execution and stream freshness are managed by the operator.

Adapted from Data Engineering Simplified's [SWIGGY — End To End Data Engineering Project](https://data-engineering-simplified.medium.com/swiggy-end-to-end-data-engineering-project-3f1af55005bf).
