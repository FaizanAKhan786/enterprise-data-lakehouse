// Power Query M Transformations — Snowflake Primary & PostgreSQL Local Connectors
// Preserves query folding before any local Power Query transformations.

// Query 1: fact_orders (Snowflake Secure View source via BI_REPORTING_WH)
let
    Source = Snowflake.Databases("placeholder_account.snowflakecomputing.com", "BI_REPORTING_WH"),
    Database = Source{[Name="ENTERPRISE_LAKEHOUSE_DEV",Kind="Database"]}[Data],
    Schema = Database{[Name="MARTS",Kind="Schema"]}[Data],
    ExecutiveOrdersView = Schema{[Name="VW_POWERBI_EXECUTIVE_ORDERS",Kind="View"]}[Data],
    ChangedTypes = Table.TransformColumnTypes(ExecutiveOrdersView, {
        {"ORDER_DATE", type date},
        {"TOTAL_AMOUNT", Currency.Type},
        {"NET_RECOGNIZED_REVENUE", Currency.Type},
        {"CAPTURED_PAYMENT_AMOUNT", Currency.Type},
        {"REFUNDED_PAYMENT_AMOUNT", Currency.Type}
    }),
    RenamedColumns = Table.RenameColumns(ChangedTypes, {
        {"ORDER_ID", "order_id"},
        {"ORDER_DATE", "order_date"},
        {"ORDER_DATE_KEY", "order_date_key"},
        {"CUSTOMER_ID", "customer_id"},
        {"ORDER_STATUS", "order_status"},
        {"ORDER_CHANNEL", "order_channel"},
        {"SHIPPING_COUNTRY", "shipping_country"},
        {"TOTAL_AMOUNT", "total_amount"},
        {"NET_RECOGNIZED_REVENUE", "net_recognized_revenue"},
        {"CAPTURED_PAYMENT_AMOUNT", "captured_payment_amount"},
        {"REFUNDED_PAYMENT_AMOUNT", "refunded_payment_amount"}
    })
in
    RenamedColumns

/*
// Query 2: Local PostgreSQL Development Connector (analytics_dw_marts)
let
    Source = PostgreSQL.Database("localhost:5432", "lakehouse_db"),
    FactOrders = Source{[Schema="analytics_dw_marts",Item="fact_orders"]}[Data],
    FilteredRecent = Table.SelectRows(FactOrders, each [order_date] >= #date(2025, 1, 1))
in
    FilteredRecent
*/
