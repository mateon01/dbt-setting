
  
    

  create  table
    "dev"."dbt_staging"."staging_date__dbt_tmp"
    
    
    
  as (
    with source as (

    select * from "dev"."ext_s3"."date"

)


SELECT
    dateid::smallint AS dateid,
    caldate::date AS caldate,
    day::character(3) AS day,
    week::smallint AS week,
    month::character(5) AS month,
    qtr::character(5) AS qtr,
    year::smallint AS year,
    holiday::boolean AS holiday,
    current_timestamp as etl_load_timestamp
FROM source
  );
  