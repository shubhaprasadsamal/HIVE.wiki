Welcome to the HIVE wiki!

https://cwiki.apache.org/confluence/display/Hive/LanguageManual+DDL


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

### Manage Table & External Table:

When you create a table in Hive, by default Hive will manage the data, which means that Hive moves the data into its warehouse directory. Alternatively, you may create an external table, which tells Hive to refer to the data that is at an existing location outside the warehouse directory. The difference between the two types of table is seen in the LOAD and DROP semantics. Let’s consider a managed table first. When you load data into a managed table, it is moved into Hive’s warehouse directory. For example:
6. Or see the Hive function reference at https://cwiki.apache.org/confluence/display/Hive/LanguageManual +UDF.
Tables | 427
CREATE TABLE managed_table (dummy STRING); LOAD DATA INPATH '/user/tom/data.txt' INTO table managed_table; will move the file hdfs://user/tom/data.txt into Hive’s warehouse directory for the managed_table table, which is hdfs://user/hive/warehouse/managed_table.7
The load operation is very fast, since it is just a move or rename within a filesystem. However, bear in mind that Hive does not check that the files in the table directory conform to the schema declared for the table, even for managed tables. If there is a mismatch, then this will become apparent at query time, often by the query returning NULL for a missing field. You can check that the data is being parsed correctly by issuing a simple SELECT statement to retrieve a few rows directly from the table.
If the table is later dropped, using: DROP TABLE managed_table; then the table, including its metadata and its data, is deleted. It bears repeating that since the initial LOAD performed a move operation, and the DROP performed a delete operation, the data no longer exists anywhere. This is what it means for Hive to manage the data. An external table behaves differently. You control the creation and deletion of the data. The location of the external data is specified at table creation time: CREATE EXTERNAL TABLE external_table (dummy STRING)  LOCATION '/user/tom/external_table'; LOAD DATA INPATH '/user/tom/data.txt' INTO TABLE external_table; With the EXTERNAL keyword, Hive knows that it is not managing the data, so it doesn’t move it to its warehouse directory. Indeed, it doesn’t even check if the external location exists at the time it is defined. This is a useful feature, since it means you can create the data lazily after creating the table. When you drop an external table, Hive will leave the data untouched and only delete the metadata. So how do you choose which type of table to use? In most cases, there is not much difference between the two (except of course for the difference in DROP semantics), so it is a just a matter of preference. As a rule of thumb, if you are doing all your processing with Hive, then use managed tables, but if you wish to use Hive and other tools on the same dataset, then use external tables. A common pattern is to use an external table to access an initial dataset stored in HDFS (created by another process), then use a Hive


# ### Joins:

**INNER JOIN:**

hive> SELECT sales.*, things.*   
FROM sales JOIN things ON (sales.id = things.id)

**OUTER JOIN:**

hive> SELECT sales.*, things.*    
> FROM sales LEFT OUTER JOIN things ON (sales.id = things.id);

hive> SELECT sales.*, things.*    
> FROM sales RIGHT OUTER JOIN things ON (sales.id = things.id)

hive> SELECT sales.*, things.*    
> FROM sales FULL OUTER JOIN things ON (sales.id = things.id)

**SEMI JOIN:**


Hive doesn’t support **IN subqueries** (at the time of writing), but you can use a LEFT SEMI JOIN to do the same thing. Consider this IN subquery, which finds all the items in the things table that are in the sales table: 

SELECT * FROM things 
WHERE things.id IN (SELECT id from sales); 

We can rewrite it as follows: 

hive> SELECT *    
> FROM things LEFT SEMI JOIN sales ON (sales.id = things.id);

There is a restriction that we must observe for LEFT SEMI JOIN queries: the right table (sales) may only appear in the ON clause. It cannot be referenced in a SELECT expression, for example.


**MAP JOIN:**

Map-side Joins allows a table to get loaded into memory ensuring a very fast join operation, performed entirely within a mapper and that too without having to use both map and reduce phases.

In case your queries frequently run with small table joins , you might see a very substantial decrease in the time taken to compute the queries after usage of map-side joins.

SELECT /*+ MAPJOIN(things) */ sales.*, things.* 
FROM sales JOIN things ON (sales.id = things.id); 

The job to execute this query has no reducers, so this query **would not work for a RIGHT or FULL OUTER JOIN**, since absence of matching can only be detected in an aggregating (reduce) step across all the inputs. 

Map joins can take advantage of bucketed tables (“Buckets” on page 430), since a mapper working on a bucket of the left table only needs to load the corresponding buckets of the right table to perform the join. The syntax for the join is the same as for the in-memory case above; however, you also need to enable the optimization with: SET hive.optimize.bucketmapjoin=true;