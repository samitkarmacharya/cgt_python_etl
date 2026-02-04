def process_text(field_name):
    """Prepend an underscore to the field name if it starts with a number."""
    if field_name[0].isdigit():
        return f"_{field_name}"
    return field_name

