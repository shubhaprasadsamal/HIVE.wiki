Welcome to the HIVE wiki!

### HIVE

> hive

show databases;

create database shubhaprasadsamal;

### To know the location of your database:

set hive.metastore.warehouse.dir;

### Access the database as folder to view:

dfs -ls /apps/hive/warehouse/shubhaprasadsamal/;

### Use the desired DB:

use shubhaprasadsamal;

### show the current database name for each commandline:

set hive.cli.print.current.db = true;

**** Create Table ****

                          create table orders(
                        > order_id int,
                        > order_date string,
                        > order_customer_id int,
                        > order_status string)
                        > row format delimited fields terminated by ','
                        > stored as textfile;

describe formatted orders;

**** Load data into Table ****

load data local inpath "file:///home/shubhaprasadsamal/data/retail_db/orders" into table orders;

select * from orders limit 10;

### Access HIVE database by SQLContext:

import org.apache.spark.sql.hive.HiveContext

val hiveContext = new HiveContext(sc)

sqlContext.sql("use shubhaprasadsamal")

sqlContext.sql("show tables").show()

sqlContext.sql("select order_status,count(1) as status_count from orders group by order_status").show()
