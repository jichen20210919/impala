# Paimon Test Tables

This README.md explain the schema and usage of paimon test tables in the folder.
the table data in the folder will be directly copied to hdfs and external paimon
tables will be created accordingly for these tables.

## paimon_non_partitioned
The subset of table ratings in movielens dataset, it is not partitioned.
the schema is:
+-----------+--------+---------+
| userid    | int    |         |
| movieid   | int    |         |
| rating    | float  |         |
| timestamp | bigint |         |
--------------------------------
## paimon_partitioned
The subset of table ratings in movielens dataset, it is partitioned.
the schema is:
+-----------+--------+---------+
| userid    | int    |         |
| movieid   | int    |         |
| rating    | float  |         |
| timestamp | bigint |         |
--------------------------------
## paimon_primitive_alltypes
The table contains all primitive types supported by paimon:
schema is:
+---------------+---------------+---------+
| name          | type          | comment |
+---------------+---------------+---------+
| bool_value    | boolean       |         |
| tiny_value    | tinyint       |         |
| small_value   | smallint      |         |
| int_value     | int           |         |
| big_value     | bigint        |         |
| float_value   | float         |         |
| double_value  | double        |         |
| decimal_value | decimal(10,2) |         |
| char_value    | char(10)      |         |
| varchar_value | varchar(100)  |         |
| binary_value  | binary        |         |
| date_value    | date          |         |
| ts_ltz_value  | timestamp     |         |
| ts_value      | timestamp     |         |
+---------------+---------------+---------+
## paimon_aggregation_pk
Primary-key table with `merge-engine=aggregation` and `sum` on `amount`.
schema is:
+--------+--------+---------+
| name   | type   | comment |
+--------+--------+---------+
| id     | int    | PK      |
| amount | bigint | sum agg |
+--------+--------+---------+
Written in two commits so merge-on-read sums key `id=1`: commit 1 `(1, 10)`,
commit 2 `(1, 20)` and `(2, 5)`. Latest snapshot rows: `(1, 30)`, `(2, 5)`.
## paimon_decimal_tbl
The table is used to support decimal related test,with various precision and scale.
the schema is:
+------+----------------+---------+
| name | type           | comment |
+------+----------------+---------+
| d1   | decimal(9,0)   |         |
| d2   | decimal(10,0)  |         |
| d3   | decimal(20,10) |         |
| d4   | decimal(38,38) |         |
| d5   | decimal(10,5)  |         |
+------+----------------+---------+
## paimon_decimal_tbl
The table is used to support decimal related test,with various precision and scale.
the schema is:
+------+----------------+---------+
| name | type           | comment |
+------+----------------+---------+
| d1   | decimal(9,0)   |         |
| d2   | decimal(10,0)  |         |
| d3   | decimal(20,10) |         |
| d4   | decimal(38,38) |         |
| d5   | decimal(10,5)  |         |
+------+----------------+---------+
## alltypes_paimon
the table is table alltypes with paimon format, it is used to support test test_scanner
for paimon format.
the schema is:
+-----------------+-----------+---------------+
| name            | type      | comment       |
+-----------------+-----------+---------------+
| id              | int       | Add a comment |
| bool_col        | boolean   |               |
| tinyint_col     | tinyint   |               |
| smallint_col    | smallint  |               |
| int_col         | int       |               |
| bigint_col      | bigint    |               |
| float_col       | float     |               |
| double_col      | double    |               |
| date_string_col | string    |               |
| string_col      | string    |               |
| timestamp_col   | timestamp |               |
| year            | int       |               |
| month           | int       |               |
+-----------------+-----------+---------------+
## alltypes_structs_paimon
the table is table alltypes_structs with paimon format, it is used to support negative
cases for complex and nested field query suuport.
+------------+---------------------------+---------+
| name       | type                      | comment |
+------------+---------------------------+---------+
| id         | int                       |         |
| struct_val | struct<                   |         |
|            |   bool_col:boolean,       |         |
|            |   tinyint_col:tinyint,    |         |
|            |   smallint_col:smallint,  |         |
|            |   int_col:int,            |         |
|            |   bigint_col:bigint,      |         |
|            |   float_col:float,        |         |
|            |   double_col:double,      |         |
|            |   date_string_col:string, |         |
|            |   string_col:string       |         |
|            | >                         |         |
| year       | int                       |         |
| month      | int                       |         |
----------------------------------------------------
## paimon_pk_mor
Primary key table (id, part) partitioned by part with 2 buckets and
'write-only'='true', so it is never compacted and reads must merge on read.
It has several commits that update and delete keys.
## paimon_pk_dv
Primary key table (id) with 'deletion-vectors.enabled'='true', with an update and a
delete.
## paimon_pk_changelog
Primary key table (id) with 'changelog-producer'='lookup', with an update and a
delete, so its changelog contains '+I', '-U', '+U' and '-D' rows. It is used to test
incremental reads (FOR SYSTEM_VERSION BETWEEN).
## paimon_append_dv
Append table with 'deletion-vectors.enabled'='true'. Rows with id 2 and 4 are
deleted through a deletion vector.
## paimon_schema_evolution
Table whose schema changed between writes: column 'added' was added, 'old_name' was
renamed to 'new_name', 'small_value' was widened from int to bigint, and 'dropped'
was dropped. Data files are written with schema-0 and schema-4.

The five tables above are generated with Spark 3.5 and paimon-spark using a Paimon
filesystem catalog:
```
spark-sql \
  --conf spark.sql.catalog.pt=org.apache.paimon.spark.SparkCatalog \
  --conf spark.sql.catalog.pt.warehouse=file:/tmp/warehouse \
  --conf spark.sql.extensions=org.apache.paimon.spark.extensions.PaimonSparkSessionExtensions
```
```
CREATE DATABASE IF NOT EXISTS pt.functional;
USE pt.functional;
CREATE TABLE paimon_pk_mor (id INT, name STRING, amount DECIMAL(10,2), part INT)
PARTITIONED BY (part)
TBLPROPERTIES ('primary-key' = 'id,part', 'bucket' = '2', 'write-only' = 'true');
INSERT INTO paimon_pk_mor VALUES
  (1, 'a', 1.10, 0), (2, 'b', 2.20, 0), (3, 'c', 3.30, 1), (4, 'd', 4.40, 1);
INSERT INTO paimon_pk_mor VALUES (2, 'b2', 22.20, 0), (5, 'e', 5.50, 1);
DELETE FROM paimon_pk_mor WHERE id = 3;
INSERT INTO paimon_pk_mor VALUES (4, 'd2', 44.40, 1), (6, 'f', 6.60, 0);

CREATE TABLE paimon_pk_dv (id INT, name STRING, amount BIGINT)
TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '1',
  'deletion-vectors.enabled' = 'true');
INSERT INTO paimon_pk_dv VALUES
  (1, 'a', 10), (2, 'b', 20), (3, 'c', 30), (4, 'd', 40);
INSERT INTO paimon_pk_dv VALUES (2, 'b2', 200), (5, 'e', 50);
DELETE FROM paimon_pk_dv WHERE id = 3;

CREATE TABLE paimon_pk_changelog (id INT, name STRING, amount BIGINT)
TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '1', 'changelog-producer' = 'lookup');
INSERT INTO paimon_pk_changelog VALUES (1, 'a', 10), (2, 'b', 20), (3, 'c', 30);
INSERT INTO paimon_pk_changelog VALUES (2, 'b2', 200), (4, 'd', 40);
DELETE FROM paimon_pk_changelog WHERE id = 3;

CREATE TABLE paimon_append_dv (id INT, name STRING)
TBLPROPERTIES ('deletion-vectors.enabled' = 'true');
INSERT INTO paimon_append_dv VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (5, 'e');
DELETE FROM paimon_append_dv WHERE id IN (2, 4);

CREATE TABLE paimon_schema_evolution (id INT, old_name STRING, small_value INT,
  dropped STRING);
INSERT INTO paimon_schema_evolution VALUES (1, 'a', 10, 'x'), (2, 'b', 20, 'y');
ALTER TABLE paimon_schema_evolution ADD COLUMN added DOUBLE;
ALTER TABLE paimon_schema_evolution RENAME COLUMN old_name TO new_name;
ALTER TABLE paimon_schema_evolution ALTER COLUMN small_value TYPE BIGINT;
ALTER TABLE paimon_schema_evolution DROP COLUMN dropped;
INSERT INTO paimon_schema_evolution VALUES (3, 'c', 30000000000, 3.5);
```
## compat
Static Paimon tables written by releases 1.0.1 through 2.1.0, in parquet,
orc, and avro. functional_schema_template.sql copies each table to HDFS and
creates an external Paimon table. QueryTest/paimon-format-compat and
paimon-format-compat-native read them.
## TODO:
Most of testing tables should be removed later once paimon write is supported
for impala, if these table generation can be easily implemented using DML or
CTAS statement.