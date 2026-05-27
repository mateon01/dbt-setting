
  
    

  create  table
    "dev"."dbt_staging"."staging_listing__dbt_tmp"
    
    
    
  as (
    with source as (

    select * from "dev"."ext_s3"."listing"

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
  );
  