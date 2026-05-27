{{ config(
    pre_hook="refresh materialized view {{ source('transformed_kinesis', 'web_sales') }}",
    tags=["finance"]
) }}

with store_source as (

    select * from {{ source('ext_mysql', 'store_sales') }}

),

web_source as (

    select * from {{ source('transformed_kinesis', 'web_sales') }}

)


SELECT
    salesid::integer AS salesid,
    'store' as salestype,
    listid::integer AS listid,
    sellerid::integer AS sellerid,
    buyerid::integer AS buyerid,
    eventid::integer AS eventid,
    dateid::smallint AS dateid,
    qtysold::smallint AS qtysold,
    pricepaid::decimal(8,2) AS pricepaid,
    commission::decimal(8,2) AS commission,
    saletime::timestamp AS saletime,
    current_timestamp as etl_load_timestamp

from store_source

UNION ALL

SELECT
    sales_data.salesid::integer AS salesid,
    'web' as salestype,
    sales_data.listid::integer AS listid,
    sales_data.sellerid::integer AS sellerid,
    sales_data.buyerid::integer AS buyerid,
    sales_data.eventid::integer AS eventid,
    sales_data.dateid::smallint AS dateid,
    sales_data.qtysold::smallint AS qtysold,
    sales_data.pricepaid::decimal(8,2) AS pricepaid,
    sales_data.commission::decimal(8,2) AS commission,
    sales_data.saletime::timestamp AS saletime,
    current_timestamp as etl_load_timestamp

from web_source
