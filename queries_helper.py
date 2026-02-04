def get_create_schema_query(schema_date, schema_name):
    return f"""
    select create_schema(
        '{schema_date}',
        '{schema_name}',
        '');
    """


def get_stage_import_query(data_type, schema_date, schema_name, stage, dump_path):
    stage_prefix = 'perm_stage' if stage == '3' else 'perm_stage1'

    # Define the suffix for each data_type
    valid_data_types = [
        'Eligibility', 'Medical', 'Pharmacy', 'Biometric', 'Contentagnostic',
        'Dental', 'Disability', 'Hra', 'Lab', 'Participation', 'Provider', 'Vendor', 'Vision'
    ]

    # Check if data_type is valid
    if data_type not in valid_data_types:
        print(f"Invalid data_type: {data_type}")
        sys.exit(1)

    # Construct the final data_type string
    self.data_type = f"{stage_prefix}_{data_type}_530"

    # Generate and return the query
    return f"""
    select {self.data_type}(
        '{self.schema_date}',
        '{self.schema_name}',
        '{dump_path}');
    """

def get_source_import_query(schema_date, schema_name, layout_name, delimiter, layout_path, mapping_info):
    return f""" 
    select raw_import_qa(
        '{schema_date}',
        '{schema_name}',
        '{layout_name}',
        '{delimiter}',
        'Y',
        '{layout_path}',
        '{mapping_info}'
    );
    """