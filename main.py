from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim, lower, split, regexp_extract, regexp_replace, to_timestamp,concat,lit

spark=SparkSession.builder.appName("").getOrCreate()

fr=spark.read.csv("C:/Users/traore/Desktop/csv/deces-2025.txt",sep="/")
fr=fr.withColumnRenamed("_c0","Nom")
fr=fr.withColumnRenamed("_c1","Localisation")
for i in fr.columns:
    fr=fr.withColumn(i,lower(trim(col(i))))
    fr=fr.withColumn(i,regexp_replace(col(i),"\\s+"," "))

fr=fr.withColumn("Id1",regexp_extract(col("Localisation"),r"([\d]+).+",1))
fr=fr.withColumn("Date",regexp_extract(col("Localisation"),r".+ ([\d]+)",1))
fr=fr.withColumn("Localisation",regexp_extract(col("Localisation"),r"[\d]+(.+) .+",1))
fr=fr.withColumn("Nom",regexp_replace(col("Nom"),r"[^a-z]"," "))
fr=fr.withColumn("Id2",regexp_extract(col("Date"),r"\d{8}(.+)",1))
fr=fr.withColumn("Date",regexp_extract("Date",r"(\d{8}).+",1))
fr=fr.withColumn("Date",to_timestamp(col("Date"),"yyyyMMdd"))
fr=fr.drop("Date_annee","Date_mois","Date_jour")
fr.show(500,False)