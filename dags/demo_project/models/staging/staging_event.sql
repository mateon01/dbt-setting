{{ config(
    tags=["finance"]
) }}
with source as (

    select * from {{ source('ext_s3', 'event') }}

)


SELECT
    eventid::integer AS eventid,
    venueid::smallint AS venueid,
    catid::smallint AS catid,
    dateid::smallint AS dateid,
    eventname::varchar(200) AS eventname,
    starttime::timestamp AS starttime,
    current_timestamp as etl_load_timestamp

from source
