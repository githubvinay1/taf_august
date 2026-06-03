# def test_sample():
#     assert True  # Replace with actual test logic

def test_spark_session1(read_data):#it will show the config file info present in table 2
    assert True


def test_count(read_data):
    source_df ,target_df,validation_config = read_data
    source_df.show()
    target_df.show()
    source_df.printSchema()
    assert source_df.count()==target_df.count()