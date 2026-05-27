{{ config(
    tags=["base"]
) }}
with source as (

    select * from {{ source('ext_s3', 'listing') }}

)


SELECT
    listid::integer AS listid,
    sellerid::integer AS sellerid,
    eventid::integer AS eventid,
    dateid::smallint AS dateid,
    numtickets::smallint AS numtickets,
    priceperticket::decimal(8,2) AS priceperticket,
    totalprice::decimal(8,2) AS totalprice,
    listtime::timestamp AS listtime,
    current_timestamp as etl_load_timestamp
from source
