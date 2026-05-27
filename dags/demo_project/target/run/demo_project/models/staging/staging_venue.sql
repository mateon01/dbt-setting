
  
    

  create  table
    "dev"."dbt_staging"."staging_venue__dbt_tmp"
    
    
    
  as (
    with source as (

    select * from "dev"."ext_s3"."venue"

)


SELECT
    venueid::smallint AS venueid,
    venuename::varchar(100) AS venuename,
    venuecity::varchar(30) AS venuecity,
    venuestate::char(2) AS venuestate,
    current_timestamp as etl_load_timestamp

from source
  );
  