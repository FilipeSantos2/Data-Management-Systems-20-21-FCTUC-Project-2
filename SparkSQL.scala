// General purpose library
import scala.xml._

// Spark data manipulation libraries
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql._
import org.apache.spark.sql.types._
import org.apache.spark.sql.functions._

// Spark machine learning libraries
import org.apache.spark.ml.feature.{HashingTF, Tokenizer}
import org.apache.spark.ml.classification.LogisticRegression
import org.apache.spark.mllib.evaluation.BinaryClassificationMetrics
import org.apache.spark.ml.Pipeline

import org.apache.spark.sql.types.{StructType, StructField, StringType, IntegerType, LongType};

val sqlContext = new org.apache.spark.sql.SQLContext(sc)


val LineOrderSchema = StructType(Seq(
    StructField("LO_ORDERKEY", LongType, true),
    StructField("LO_LINENUMBER", LongType, true),
    StructField("LO_CUSTKEY", IntegerType, true),
    StructField("LO_PARTKEY", IntegerType, true),
    StructField("LO_SUPPKEY", IntegerType, true),
    StructField("LO_ORDERDATE", IntegerType, true),
    StructField("LO_ORDERPRIOTITY", StringType, true),
    StructField("LO_SHIPPRIOTITY", IntegerType, true),
    StructField("LO_QUANTITY", LongType, true),
    StructField("LO_EXTENDEDPRICE", LongType, true),
    StructField("LO_ORDTOTALPRICE", LongType, true),
    StructField("LO_DISCOUNT", LongType, true),
    StructField("LO_REVENUE", LongType, true),
    StructField("LO_SUPPLYCOST", LongType, true),
    StructField("LO_TAX", LongType, true),
    StructField("LO_COMMITDATE", IntegerType, true),
    StructField("LO_SHIPMODE", StringType, true),
    StructField("TMP", StringType, true)
    ))

val dLineOrderSchema = sqlContext.read.format("com.databricks.spark.csv").option("header", "false").option("delimiter","|").option("inferSchema","true").option("quote",null).schema(LineOrderSchema).load("/home/user/Desktop/Files/lineorder.tbl")


val DateSchema = StructType(Seq(
    StructField("D_DATEKEY", IntegerType, true),
    StructField("D_DATE", StringType, true),
    StructField("D_DAYOFWEEK", StringType, true),
    StructField("D_MONTH", StringType, true),
    StructField("D_YEAR", IntegerType, true),
    StructField("D_YEARMONTHNUM", IntegerType, true),
    StructField("D_YEARMONTH", StringType, true),
    StructField("D_DAYNUMINWEEK", IntegerType, true),
    StructField("D_DAYNUMINMONTH", IntegerType, true),
    StructField("D_DAYNUMINYEAR", IntegerType, true),
    StructField("D_MONTHNUMINYEAR", IntegerType, true),
    StructField("D_WEEKNUMINYEAR", IntegerType, true),
    StructField("D_SELLINGSEASON", StringType, true),
    StructField("D_LASTDAYINWEEKFL", IntegerType, true),
    StructField("D_LASTDAYINMONTHFL", IntegerType, true),
    StructField("D_HOLIDAYFL", IntegerType, true),
    StructField("D_WEEKDAYFL", IntegerType, true),
    StructField("TMP", StringType, true)
    ))

val dDateSchema = sqlContext.read.format("com.databricks.spark.csv").option("header", "false").option("delimiter","|").option("inferSchema","true").option("quote",null).schema(DateSchema).load("/home/user/Desktop/Files/date.tbl")

val PartSchema = StructType(Seq(
    StructField("P_PARTKEY", IntegerType, true),
    StructField("P_NAME", StringType, true),
    StructField("P_MFGR", StringType, true),
    StructField("P_CATEGORY", StringType, true),
    StructField("P_BRAND1", StringType, true),
    StructField("P_COLOR", StringType, true),
    StructField("P_TYPE", StringType, true),
    StructField("P_SIZE", IntegerType, true),
    StructField("P_CONTAINER", StringType, true),
    StructField("TMP", StringType, true)
    ))

val dPartSchema = sqlContext.read.format("com.databricks.spark.csv").option("header", "false").option("delimiter","|").option("inferSchema","true").option("quote",null).schema(PartSchema).load("/home/user/Desktop/Files/part.tbl")

val SUPPLIERSchema = StructType(Seq(
    StructField("S_SUPPKEY", IntegerType, true),
    StructField("S_NAME", StringType, true),
    StructField("S_ADDRESS", StringType, true),
    StructField("S_CITY", StringType, true),
    StructField("S_NATION", StringType, true),
    StructField("S_REGION", StringType, true),
    StructField("S_PHONE", StringType, true),
    StructField("TMP", StringType, true)
    ))

val dSUPPLIER = sqlContext.read.format("com.databricks.spark.csv").option("header", "false").option("delimiter","|").option("inferSchema","true").option("quote",null).schema(SUPPLIERSchema).load("/home/user/Desktop/Files/supplier.tbl")

val CustomerSchema = StructType(Seq(
    StructField("C_CUSTKEY", IntegerType, true),
    StructField("C_NAME", StringType, true),
    StructField("C_ADDRESS", StringType, true),
    StructField("C_CITY", StringType, true),
    StructField("C_NATION", StringType, true),
    StructField("C_REGION", StringType, true),
    StructField("C_PHONE", StringType, true),
    StructField("C_MKTSEGMENT", StringType, true),
    StructField("TMP", StringType, true)
    ))

val dCustomer = sqlContext.read.format("com.databricks.spark.csv").option("header", "false").option("delimiter","|").option("inferSchema","true").option("quote",null).schema(CustomerSchema).load("/home/user/Desktop/Files/customer.tbl")


dLineOrderSchema.write.parquet("/home/user/Desktop/Files/ssb");
dDateSchema.write.parquet("/home/user/Desktop/Files/ssb-date");
dPartSchema.write.parquet("/home/user/Desktop/Files/ssb-part");
dSUPPLIER.write.parquet("/home/user/Desktop/Files/ssb-supplier");
dCustomer.write.parquet("/home/user/Desktop/Files/ssb-customer");

sqlContext.setConf("spark.sql.parquet.compression.codec", "snappy");

val pLineOrder = sqlContext.read.parquet("/home/user/Desktop/Files/ssb");
val pDate = sqlContext.read.parquet("/home/user/Desktop/Files/ssb-date");
val pPart = sqlContext.read.parquet("/home/user/Desktop/Files/ssb-part");
val pSupplier = sqlContext.read.parquet("/home/user/Desktop/Files/ssb-supplier");
val pCustomer = sqlContext.read.parquet("/home/user/Desktop/Files/ssb-customer");

pLineOrder.registerTempTable("lineorder");
pDate.registerTempTable("date");
pPart.registerTempTable("part");
pSupplier.registerTempTable("supplier");
pCustomer.registerTempTable("customer");

val sql=sqlContext.sql("select sum(LO_REVENUE) as revenue from lineorder,date where LO_ORDERDATE = D_DATEKEY and D_YEAR = 1993 and LO_DISCOUNT between 1 and 3 and LO_QUANTITY < 25")


val sql21=sqlContext.sql("select sum(LO_REVENUE), D_YEAR, P_BRAND1 from lineorder, date, part, supplier where LO_ORDERDATE = D_DATEKEY and LO_PARTKEY = P_PARTKEY and LO_SUPPKEY = S_SUPPKEY and P_CATEGORY = 'MFGR#12' and S_REGION = 'AMERICA' group by D_YEAR, P_BRAND1 order by D_YEAR, P_BRAND1")


val sql31=sqlContext.sql("select C_NATION, S_NATION, D_YEAR, sum(LO_REVENUE) as revenue from customer, lineorder, supplier, date where LO_CUSTKEY = C_CUSTKEY and LO_SUPPKEY = S_SUPPKEY and LO_ORDERDATE = D_DATEKEY and C_REGION = 'ASIA' and S_REGION = 'ASIA' and D_YEAR >= 1992 and D_YEAR <= 1997 group by C_NATION, S_NATION, D_YEAR order by D_YEAR asc, revenue desc")


val sql41=sqlContext.sql("select     D_YEAR, C_NATION,    sum(LO_REVENUE - LO_SUPPLYCOST) as profit from     date, customer, supplier, part, lineorder where     LO_CUSTKEY = C_CUSTKEY    and LO_SUPPKEY = S_SUPPKEY    and LO_PARTKEY = P_PARTKEY   and LO_ORDERDATE = D_DATEKEY    and C_REGION = 'AMERICA'    and S_REGION = 'AMERICA'    and (P_MFGR = 'MFGR#1' or P_MFGR = 'MFGR#2') group by     D_YEAR, C_NATION order by     D_YEAR, C_NATION")







sqlContext.sql("select sum(LO_REVENUE) as revenue from lineorder,date where LO_ORDERDATE = D_DATEKEY and D_YEAR = 1993 and LO_DISCOUNT between 1 and 3 and LO_QUANTITY < 25").show();


sqlContext.sql("select sum(LO_REVENUE), D_YEAR, P_BRAND1 from lineorder, date, part, supplier where LO_ORDERDATE = D_DATEKEY and LO_PARTKEY = P_PARTKEY and LO_SUPPKEY = S_SUPPKEY and P_CATEGORY = 'MFGR#12' and S_REGION = 'AMERICA' group by D_YEAR, P_BRAND1 order by D_YEAR, P_BRAND1").show();


sqlContext.sql("select C_NATION, S_NATION, D_YEAR, sum(LO_REVENUE) as revenue from customer, lineorder, supplier, date where LO_CUSTKEY = C_CUSTKEY and LO_SUPPKEY = S_SUPPKEY and LO_ORDERDATE = D_DATEKEY and C_REGION = 'ASIA' and S_REGION = 'ASIA' and D_YEAR >= 1992 and D_YEAR <= 1997 group by C_NATION, S_NATION, D_YEAR order by D_YEAR asc, revenue desc").show();


sqlContext.sql("select     D_YEAR, C_NATION,    sum(LO_REVENUE - LO_SUPPLYCOST) as profit from     date, customer, supplier, part, lineorder where     LO_CUSTKEY = C_CUSTKEY    and LO_SUPPKEY = S_SUPPKEY    and LO_PARTKEY = P_PARTKEY   and LO_ORDERDATE = D_DATEKEY    and C_REGION = 'AMERICA'    and S_REGION = 'AMERICA'    and (P_MFGR = 'MFGR#1' or P_MFGR = 'MFGR#2') group by     D_YEAR, C_NATION order by     D_YEAR, C_NATION").show();