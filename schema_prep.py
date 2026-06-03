#this file run saperatly
# Import SparkSession
from pyspark.sql import SparkSession
from pyspark.sql.types import StructField, StructType
import json


# Create SparkSession
spark = SparkSession.builder \
    .master("local[1]") \
    .appName("SparkByExamples.com") \
    .getOrCreate()

df= spark.read.csv("C:/Users/vinaygu/PycharmProjects/taf_august/input_files/customer_data/customer_data_01.csv",header='True',inferSchema='True')

print(df.schema.json())
#first run above code  and run this file , copy the output and paste in jsonformatter on google, then
#paste the formated json to the schema.json file and change whatever you want to do in schema
# then create schema in below code, first we read the schema.json file then convert into StrutType and StructField
#below paste the schema.json path
#we made changes manualy like customer id = longType before it was integer, remove whitespaces in email,customer_id,batch#_id
with open("C:/Users/vinaygu/PycharmProjects/taf_august/tests/table1/schema.json",'r') as f:
    schema = StructType.fromJson(json.load(f))
    #this above code we shift in utility ,general_lib and fix in one fuction son we can use in this read_file if condition
print("schema is : " , schema)
print("=="*100)
#IMP = above schema we converted in structType
#now we covert that strucktype in real schema using  above schema variable(schema = StructType.fromJson(json.load(f)))
#spark.read.schema(schema)== it is using above updated json structType schema
#in short we put above updated schema in below dataframe
df_schema= spark.read.schema(schema).csv("C:/Users/vinaygu/PycharmProjects/taf_august/input_files/customer_data/customer_data_01.csv",header='True')
df_schema.show()
# print schema in spark format below
df_schema.printSchema()