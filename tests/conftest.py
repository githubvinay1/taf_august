import pytest
import yaml
from numpy.distutils.conv_template import header
from src.utility.read_file_lib import read_file
from src.utility.read_db_lib import read_db
from pyspark.sql import SparkSession
import os
import yaml
from src.utility.general_lib import read_schema

@pytest.fixture(scope='session')# session means this code execute only once
def spark_session():# we create spark session under function so we can use this anywhere but it is in conftest file so we cant use in othe file thats why we create fixture on top of this funcion
    print("This is spark session fixture")
    print("this is spark session fixture")
    taf_august = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    sql_server_jar = os.path.join(taf_august, 'jars', 'mssql-jdbc-12.2.0.jre8.jar')
    postgres_jar = os.path.join(taf_august, 'jars', 'postgresql-42.7.8.jar')
    # aws_bundle_jar = os.path.join(taf_august, 'jars', 'aws-java-sdk-bundle-1.12.262.jar')
    # hadoop_aws_jar = os.path.join(taf_august, 'jars', 'hadoop-aws-3.3.4.jar')
    # red_shift_jar = os.path.join(taf_august, 'jars', 'redshift-jdbc42-2.1.0.9.jar')
    jar_path = sql_server_jar + ',' + postgres_jar #+ ',' + aws_bundle_jar + ',' + hadoop_aws_jar + ',' + red_shift_jar

    # cred_file_path = "C:/Users/vinaygu/PycharmProjects/taf_august/cred_files/cred_config.yml"
    # print(cred_file_path)
    # with open(cred_file_path, "r") as file:
    #     creds = yaml.safe_load(file)['s3_qa']

    print("jar_path", jar_path)
    spark = (SparkSession.builder.master('local[1]')
             .config("spark.jars", jar_path)
             .config("spark.driver.extraClassPath", jar_path)
             .config("spark.executor.extraClassPath", jar_path)
             # .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")

             .appName("ETL Automation FW").getOrCreate())

    # spark.sparkContext.setLogLevel("INFO")
    return spark





@pytest.fixture(scope='module') # this will use in below read_data function
def read_config(request):#request means directiry show where the file is available. request fuxture is used to fetch a config.yml file path search
    dir_path = request.node.fspath.dirname # this will search the loction up to table1 only then below line fetch exact config.yml file path
    config_path = os.path.join(dir_path,'config.yml')#dir_path = collect path till table1 then we explicitly mension the file name config.yml then it gives the exact path
    with open(config_path,'r') as f: #now this will open the yaml file
        config_data = yaml.safe_load(f)
    #return dir_path, config_path , config_data #only last is imp but for understanding i keep all
    return config_data

@pytest.fixture(scope='module') # we mension fuction in test_cases then this function trigger two above function =spark_session,read_config
def read_data(spark_session,read_config,request):#added request for taking schema from schema.json , why we add = we want folder path dynamically thats why we add request fixture
    spark = spark_session
    config_data = read_config
    dir_path = request.node.fspath.dirname # it releted to request,generate schema.json file , it will generate a path for every file(ex.table1 path, table2path)
    #this dir_path is write like a above we write in read_config to extract file , remaining code write in general_lib.py
    #then we path this dir path in below if condition read file
    #also we add this dir_path to read_file_lib.py read_file function
    print("spark is :", spark)
    print("config is :", config_data)# here only we read the path now . after this we will read the data here

    print("==" * 50)#we have source and target diff data in config.yaml file so above we get all data , if we want diff sorce and diff target then we do below
    source_config = config_data['source']
    print("source_config ==", source_config)
    print("==" * 50)
    target_config = config_data['target']
    print("target_config ==", target_config)
    validation_config = config_data['validations'] #this we write here and return below so we can use this is count check test case as we need config details there as validation : key_columns


#now fetch the data from source file as we have a data in dict format. so we call keys and value, key = type or path
    # print("source_config['type'] :", source_config['type'])
    # print("source_config['path'] :", source_config['path'])
    # print("source_config['schema'] :", source_config['schema'])
    # print("source_config['options'] :", source_config['options'])
    # print("source_config['exclude_cols'] :", source_config['exclude_cols'])
    #
    # print("target_config['type'] :", target_config['type'])
    # print("target_config['path'] :", target_config['path'])
    # print("target_config['schema'] :", target_config['schema'])
    # print("target_config['options'] :", target_config['options'])
    # print("target_config['exclude_cols'] :", target_config['exclude_cols'])
# now we are writing some condition
#     if source_config['type'] == 'database':
#         pass
#     else:
#         source_df = spark.read.csv(path = source_config['path'], header=source_config['options']['header']) # we put path and need to provide header so with the help of above print statement we do. as header is under option.
#         source_df.show()
#this above code is working but only for csv format so below we write other code for use any parquet or avro format

    if source_config['type'] == 'database':
        if source_config['transformation'][1].lower() == 'python' and source_config['transformation'][0].lower() == 'y':
            python_file_path = os.path.join(dir_path, 'transformation.py')
            print("python file name", python_file_path)
            #subprocess.run(["python", python_file_path])
        source_df = read_db(config=source_config, spark=spark, dir_path=dir_path)
    else:
        source_df = read_file(config=source_config, spark=spark, dir_path=dir_path) #read file function is in utility

    if target_config['type'] == 'database':
        target_df = read_db(config=target_config, spark=spark, dir_path=dir_path)
    else:
        target_df = read_file(config=target_config, spark=spark, dir_path=dir_path)

    return source_df , target_df , validation_config# this validation config we use in test case count check as we need key column details from config.yaml file
    #return source_df.drop(*source_config['exclude_cols']), target_df.drop(*target_config['exclude_cols']) #drop is excepting string value but we have in list so we use * it converts in string







