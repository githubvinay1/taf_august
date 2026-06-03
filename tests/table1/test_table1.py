# def test_spark_session(spark_session): # this spark seesion we are using from conftest file with the help of fixture
#     assert True

# def test_spark_session1(read_data): #it will show the config file info present in table 1
#     assert True

from src.data_validations.count_check import count_check
def test_count(read_data):#validation_config  we add here from conftest to get key column as they are in config.yml, we alredy return in conftest so we can use here
    source_df ,target_df , validation_config  = read_data
    key_columns = validation_config['count_check']['key_columns'] # this fetch from config.yml,
    status = count_check(source_df = source_df,target_df = target_df,key_columns=key_columns)
    assert status.upper() == 'PASS'



