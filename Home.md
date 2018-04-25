Welcome to the HIVE wiki!

### HIVE

> hive

show databases;

create database if not exists shubhaprasadsamal;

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

**** To get back the code which we write to create Table: ****

show create table orders;

**** Load Data Command ****

**** Load data into Table from Local file system ****


load data local inpath "file:///home/shubhaprasadsamal/data/retail_db/orders" into table orders;

In the case of "local", the above command behaves like a "-put" command i.e. copy and paste the data

OR

**** Load data into Table from HDFS file system ****

load data inpath '/user/shubhaprasadsamal/data/retail_db/orders' into table orders;

In the case of "without local", the above command behaves like a "-mv" command i.e. cut and paste the data

select * from orders limit 10;

### hive -e

When we write query in hive mode, cursor wait for us to provide the command to execute, but with "hive -e", cursor executes the command and exit automatically. In this case we don't have to get into hive mode:

[shubhaprasadsamal@gw01 ~]$ hive -e "use shubhaprasadsamal; select * from orders limit 10"

### Create Table without foramt and Insert Data:

                          create table department (
                          department_id int,
                          department_name string);


Insert into department values (1,'IT');

Insert into department values (2,'Marketing');

Insert into department values (3,'Finance');

select * from department;
OK
1       IT
2       Marketing
3       Finance

dfs -cat /apps/hive/warehouse/shubhaprasadsamal.db/department/000000_0;
1IT

Special character is coming since we didn't define the format type while creating the table. Hence it's importatnt to define format type while creating table in HIVE.

### Create Table and save the table in hdfs file:


                          create table departments (
                        > department_id int,
                        > department_name string)
                        > row format delimited fields terminated by ","
                        > stored as textfile
                        > location '/user/shubhaprasadsamal/data/hive/';

### Load data with OVERWRITE into table:

create table deparments_overwrite (
department_id int,
department_name string)
row format delimited fields terminated by ','
stored as textfile;

load data local inpath '/data/retail_db/departments' into table deparments_overwrite;

dfs -ls /apps/hive/warehouse/shubhaprasadsamal.db/deparments_overwrite; -- Will find only one file

load data local inpath '/data/retail_db/departments' into table deparments_overwrite;

dfs -ls /apps/hive/warehouse/shubhaprasadsamal.db/deparments_overwrite; -- Will find two file since "Load into" works as appending the data

load data local inpath '/data/retail_db/departments' overwrite into table deparments_overwrite;

dfs -ls /apps/hive/warehouse/shubhaprasadsamal.db/deparments_overwrite; -- Will find only One file since it will delete all the previous ones and load 



### Access HIVE database by SQLContext from SPARK:

import org.apache.spark.sql.hive.HiveContext

val hiveContext = new HiveContext(sc)

sqlContext.sql("use shubhaprasadsamal") -- 04/24/2018 didn't work hence used hiveContext in place of sqlContext;04/25-working fine since sqlContext is an extension of HiveContext

sqlContext.sql("show tables").show()    -- 04/24/2018 didn't work hence used hiveContext in place of sqlContext;04/25-working fine

sqlContext.sql("select order_status,count(1) as status_count from orders group by order_status").show() -- 04/24/2018 didn't work hence used hiveContext in place of sqlContext;04/25-working fine

**** Three different ways to access HIVE table and view the data from SPARK:


sqlContext.sql("select * from departments").collect.foreach(println)

sqlContext.sql("select * from departments").show()

sqlContext.sql("select * from departments").map(rec => rec.mkString("\t")).collect().foreach(println)

### Save as Table from spark into HIVE database:

#### **** From Spark Context ****


sqlContext.sql("use shubhaprasadsamal")

val s = sqlContext.sql("select * from departments")

s.saveAsTable("Spark_Departments")


#### **** From HIVE Context ****

Select * from Spark_Departments;

Select * from departments;

### Partitioning & Bucketing

#### Partitioning: (PARTITIONED BY)

*Hive organizes tables into partitions. It is a way of dividing a table into related parts based on the values of partitioned columns such as date, city, and department. Using partition, it is easy to query a portion of the data.*

*Tables or partitions are sub-divided into buckets, to provide extra structure to the data that may be used for more efficient querying. Bucketing works based on the value of hash function of some column of a table.*

*For example, a table named Tab1 contains employee data such as id, name, dept, and yoj (i.e., year of joining). Suppose you need to retrieve the details of all employees who joined in 2012. A query searches the whole table for the required information. However, if you partition the employee data with the year and store it in a separate file, it reduces the query processing time. The following example shows how to partition a file and its data:*

*The following file contains employeedata table.*

*/tab1/employeedata/file1*

id, name, dept, yoj
1, gopal, TP, 2012
2, kiran, HR, 2012
3, kaleel,SC, 2013
4, Prasanth, SC, 2013
*The above data is partitioned into two files using year.*

*/tab1/employeedata/2012/file2*

1, gopal, TP, 2012
2, kiran, HR, 2012
*/tab1/employeedata/2013/file3*

3, kaleel,SC, 2013
4, Prasanth, SC, 2013


**** Partition Orders table by order_status field ****

*The column by which you are trying to partition the table, that column should not be there in the list of <Column Name> and <Data Types>*


CREATE TABLE orders_partitioned(

  > order_id int, 

  > order_date string, 

  > order_customer_id int)

  > partitioned by (order_status string)

  > ROW FORMAT DELIMITED 

  > FIELDS TERMINATED BY ',' ;

#### Static Way:

alter table [table_name] add partitioned(order_status = 'COMPLETE');

"Load data" command works with partitioned table only when the data is processed properly according to the partition.


> insert into table orders_partitioned partition (order_status = 'COMPLETE')
> select order_id,order_date,order_customer_id from orders where order_status = 'COMPLETE';

> insert into table orders_partitioned partition (order_status = 'CLOSED')
> select order_id,order_date,order_customer_id from orders where order_status = 'CLOSED';


dfs -ls /apps/hive/warehouse/shubhaprasadsamal.db/orders_partitioned/;

truncate table orders_partitioned;

#### Dynamic Way:

set hive.exec.dynamic.partition.mode = nonstrict;

set hive.exec.dynamic.partition = true;

> insert into table orders_partitioned partition (order_status)
> select * from orders;

dfs -ls /apps/hive/warehouse/shubhaprasadsamal.db/orders_partitioned/;


**** Partition Orders table by month (order_date field) ****

                        > CREATE TABLE orders_partitioned_month(
                        > order_id int, 
                        > order_date string, 
                        > order_customer_id int,
                        > order_status string)
                        > partitioned by (order_month int)
                        > ROW FORMAT DELIMITED 
                        > FIELDS TERMINATED BY ',' ;

                        > insert into orders_partitioned_month partition (order_month)
                        > select order_id,order_date,order_customer_id,order_status,
                        > CAST(substr(order_date,6,2) as int) order_month
                        > from orders;                                          -- Having some issue
                                                                                -- 11/17 Working fine (comma was missing before CAST)

[shubhaprasadsamal@gw01 ~]$ hadoop fs -ls /apps/hive/warehouse/shubhaprasadsamal.db/orders_partitioned_month  -- You will find 12 files (each for every single month)

**** How to remove Partition: ****

alter table orders_partitioned_month drop partition (order_month = 1);

alter table orders_partitioned_month drop partition (order_month = 2);

*once we drop the partition, will lose those data from the table since the table is a partitioned by a particular column and hence could not hold the unpartitioned data*

[shubhaprasadsamal@gw01 ~]$ hadoop fs -ls /apps/hive/warehouse/shubhaprasadsamal.db/orders_partitioned_month  -- You will find 10 files

#### Bucketing: (CLUSTERED BY)

*To better understand how partitioning and bucketing works, please take a look at how data is stored in hive. Let's say you have a table*

CREATE TABLE mytable ( 
         name string,
         city string,
         employee_id int ) 
PARTITIONED BY (year STRING, month STRING, day STRING) 
CLUSTERED BY (employee_id) INTO 256 BUCKETS
*You insert some data into a partition for 2015-12-02. Hive will then store data in a directory hierarchy, such as:*

*/user/hive/warehouse/mytable/y=2015/m=12/d=02*

*As such, it is important to be careful when partitioning. As a general rule of thumb, when choosing a field for partitioning, the field should not have a high cardinality - the term 'cardinality' refers to the number of possible values a field can have. For instance, if you have a 'country' field, the countries in the world are about 300, so cardinality would be ~300. For a field like 'timestamp_ms', which changes every millisecond, cardinality can be billions. The cardinality of the field relates to the number of directories that could be created on the file system. As an example, if you partition by employee_id and you have millions of employees, you may end up having millions of directories in your file system.*

*Clustering, aka bucketing, on the other hand, will result in a fixed number of files, since you specify the number of buckets. What hive will do is to take the field, calculate a hash and assign a record to that bucket.*



                        > CREATE TABLE orders_bucketed(
                        > order_id int, 
                        > order_date string, 
                        > order_customer_id int,
                        > order_status string)
                        > clustered by (order_id) into 16 buckets
                        > ROW FORMAT DELIMITED 
                        > FIELDS TERMINATED BY ',' ;



                        > insert into orders_bucketed
                        > select * from orders;


dfs -ls /apps/hive/warehouse/shubhaprasadsamal.db/orders_bucketed   ---- Bucketing didn't happen


truncate table orders_bucketed;

set hive.enforce.bucketing = true;


                        > insert into orders_bucketed
                        > select * from orders;


dfs -ls /apps/hive/warehouse/shubhaprasadsamal.db/orders_bucketed;