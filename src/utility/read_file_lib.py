# def read_file(config , spark):
# #     # # config = it is a general paramert name we can add any source_config or target_config
# #     # """ #  config = it shows the info about weather it is source_config or target_config
# #     #     #spark = spark session
# #     #     #return = spark dataframe """
# #     # # now take all info from config.yaml and covert also in lower
#     path = config['path']
#     file_type = config['type'].lower()
#     schema = config['schema']
#     options = config['options']
#     exclude_cols = config['exclude_cols']
#
#     if file_type == 'csv':
#         df = spark.read.csv(path =path , header=options['header'])
#
#     elif file_type == 'json':
#         df = spark.read.json(path=path, multiLine=options['multiline'])
#
#     elif file_type == 'parquet':
#         df = spark.read.parquet(path = path)
#
#     elif file_type == 'avro':
#         df = spark.read.format('avro').load(path=path)
#     else:
#         raise ValueError(f"Unsupported file type: {file_type}")
#     return df

#above giving error so we make below


from src.utility.general_lib import read_schema, flatten



def read_file(config, spark,dir_path):
    path = config['path']
    file_type = config['type']
    schema = config['schema']
    options = config.get('options', {})# this is dynamic anything can take from option


    if file_type == 'csv':
        if schema == 'Y': # this we refer from schema.json and mostly schema_prep.py
            schema_json = read_schema(dir_path)
            #before it was like = df = spark.read.schema(schema).csv(path=path, header=options.get('header', True), inferSchema=options.get('inferSchema', True))# before it was harcoded directly take from schema_prep.py
            df = spark.read.schema(schema_json).csv(path=path, header=options.get('header', True),inferSchema=options.get('inferSchema', True))
        else:
            df = spark.read.csv(path=path, header=options.get('header', True), inferSchema=options.get('inferSchema', True))

    elif file_type == 'json':
        df = spark.read.json(path=path, multiLine=options.get('multiline', True))#multiLine spelling should be this
        if options.get('flatten') == 'Y':
            df = flatten(df)  # this take from src,utility,general_lib.py

    elif file_type == 'parquet':
        df = spark.read.parquet(path)

    elif file_type == 'avro':
        df = spark.read.format('avro').load(path)

    elif file_type == 'txt': #if file is text then we need to keep format is CSV
        df = spark.read.format('csv').load(path=path, header=options.get('header', True),sep=options.get('delimiter' ,","))

    else:
        raise ValueError(f"Unsupported file type: {file_type}")

    return df
