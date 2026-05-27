{{ config(
    tags=["base"]
) }}
with source as (

    select * from {{ source('ext_s3', 'category') }}

)

select
    catid::smallint AS catid,
    catgroup::varchar(10) AS catgroup,
    catname::varchar(10) AS catname,
    catdesc::varchar(50) AS catdesc,
    current_timestamp as etl_load_timestamp

from source

