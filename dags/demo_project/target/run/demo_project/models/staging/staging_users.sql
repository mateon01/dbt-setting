
  
    

  create  table
    "dev"."dbt_staging"."staging_users__dbt_tmp"
    
    
    
  as (
    with source as (

    select * from "dev"."ext_s3"."users"

)


SELECT
    userid::integer AS userid,
    username::char(8) AS username,
    firstname::varchar(30) AS firstname,
    lastname::varchar(30) AS lastname,
    city::varchar(30) AS city,
    state::char(2) AS state,
    email::varchar(100) AS email,
    phone::char(14) AS phone,
    likesports::boolean AS likesports,
    liketheatre::boolean AS liketheatre,
    likeconcerts::boolean AS likeconcerts,
    likejazz::boolean AS likejazz,
    likeclassical::boolean AS likeclassical,
    likeopera::boolean AS likeopera,
    likerock::boolean AS likerock,
    likevegas::boolean AS likevegas,
    likebroadway::boolean AS likebroadway,
    likemusicals::boolean AS likemusicals,
    current_timestamp as etl_load_timestamp
FROM source
  );
  