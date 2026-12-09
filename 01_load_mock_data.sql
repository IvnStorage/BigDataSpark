BEGIN;
\set csv_columns 'id,customer_first_name,customer_last_name,customer_age,customer_email,customer_country,customer_postal_code,customer_pet_type,customer_pet_name,customer_pet_breed,seller_first_name,seller_last_name,seller_email,seller_country,seller_postal_code,product_name,product_category,product_price,product_quantity,sale_date,sale_customer_id,sale_seller_id,sale_product_id,sale_quantity,sale_total_price,store_name,store_location,store_city,store_state,store_country,store_phone,store_email,pet_category,product_weight,product_color,product_size,product_brand,product_material,product_description,product_rating,product_reviews,product_release_date,product_expiry_date,supplier_name,supplier_contact,supplier_email,supplier_phone,supplier_address,supplier_city,supplier_country'
CREATE TABLE mock_data (
    id text,
    customer_first_name text,
    customer_last_name text,
    customer_age text,
    customer_email text,
    customer_country text,
    customer_postal_code text,
    customer_pet_type text,
    customer_pet_name text,
    customer_pet_breed text,
    seller_first_name text,
    seller_last_name text,
    seller_email text,
    seller_country text,
    seller_postal_code text,
    product_name text,
    product_category text,
    product_price text,
    product_quantity text,
    sale_date text,
    sale_customer_id text,
    sale_seller_id text,
    sale_product_id text,
    sale_quantity text,
    sale_total_price text,
    store_name text,
    store_location text,
    store_city text,
    store_state text,
    store_country text,
    store_phone text,
    store_email text,
    pet_category text,
    product_weight text,
    product_color text,
    product_size text,
    product_brand text,
    product_material text,
    product_description text,
    product_rating text,
    product_reviews text,
    product_release_date text,
    product_expiry_date text,
    supplier_name text,
    supplier_contact text,
    supplier_email text,
    supplier_phone text,
    supplier_address text,
    supplier_city text,
    supplier_country text,
    source_file text NOT NULL DEFAULT current_setting('lab.source_file'),
    PRIMARY KEY (source_file, id)
);
SET LOCAL lab.source_file = 'MOCK_DATA (1).csv';
COPY mock_data (:csv_columns) FROM '/csv/MOCK_DATA (1).csv' WITH (FORMAT csv, HEADER true, ENCODING 'UTF8');
SET LOCAL lab.source_file = 'MOCK_DATA (2).csv';
COPY mock_data (:csv_columns) FROM '/csv/MOCK_DATA (2).csv' WITH (FORMAT csv, HEADER true, ENCODING 'UTF8');
SET LOCAL lab.source_file = 'MOCK_DATA (3).csv';
COPY mock_data (:csv_columns) FROM '/csv/MOCK_DATA (3).csv' WITH (FORMAT csv, HEADER true, ENCODING 'UTF8');
SET LOCAL lab.source_file = 'MOCK_DATA (4).csv';
COPY mock_data (:csv_columns) FROM '/csv/MOCK_DATA (4).csv' WITH (FORMAT csv, HEADER true, ENCODING 'UTF8');
SET LOCAL lab.source_file = 'MOCK_DATA (5).csv';
COPY mock_data (:csv_columns) FROM '/csv/MOCK_DATA (5).csv' WITH (FORMAT csv, HEADER true, ENCODING 'UTF8');
SET LOCAL lab.source_file = 'MOCK_DATA (6).csv';
COPY mock_data (:csv_columns) FROM '/csv/MOCK_DATA (6).csv' WITH (FORMAT csv, HEADER true, ENCODING 'UTF8');
SET LOCAL lab.source_file = 'MOCK_DATA (7).csv';
COPY mock_data (:csv_columns) FROM '/csv/MOCK_DATA (7).csv' WITH (FORMAT csv, HEADER true, ENCODING 'UTF8');
SET LOCAL lab.source_file = 'MOCK_DATA (8).csv';
COPY mock_data (:csv_columns) FROM '/csv/MOCK_DATA (8).csv' WITH (FORMAT csv, HEADER true, ENCODING 'UTF8');
SET LOCAL lab.source_file = 'MOCK_DATA (9).csv';
COPY mock_data (:csv_columns) FROM '/csv/MOCK_DATA (9).csv' WITH (FORMAT csv, HEADER true, ENCODING 'UTF8');
SET LOCAL lab.source_file = 'MOCK_DATA.csv';
COPY mock_data (:csv_columns) FROM '/csv/MOCK_DATA.csv' WITH (FORMAT csv, HEADER true, ENCODING 'UTF8');
ALTER TABLE mock_data ALTER COLUMN source_file DROP DEFAULT;
COMMIT;
