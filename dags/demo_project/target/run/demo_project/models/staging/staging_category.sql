
  
    

  create  table
    "dev"."dbt_staging"."staging_category__dbt_tmp"
    
    
    
  as (
    with source as (

    select * from "dev"."ext_s3"."category"

)

select
    catid::smallint AS catid,
    catgroup::varchar(10) AS catgroup,
    catname::varchar(10) AS catname,
    catdesc::varchar(50) AS catdesc,
    current_timestamp as etl_load_timestamp

from source
  );
  