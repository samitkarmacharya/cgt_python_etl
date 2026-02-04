# SMT Import Script

This project provides CLI scripts to load source data into Redshift, optionally transform it in Python, and write transformed output back to S3.

## Requirements

- Python 3.9+
- AWS credentials available in the environment (for S3 access)
- Redshift connection details in `.env`

## Environment Variables

Create a `.env` file (or export these values) with:

- `DB_HOST`
- `DB_PORT`
- `DB_USER`
- `DB_PASSWORD`
- `PGT_REQUEST_URL`
- `PGT_URL`
- `HOST_URL`
- `TGT_REQUEST_URL`
- `LAYOUT_SEARCH_URL`
- `FME_USERNAME`
- `FME_PASSWORD`

AWS credentials can be provided via the standard AWS environment variables, shared credentials file, or instance profile.

## Scripts

### `source_import_cli.py`

Loads layout metadata, creates schema, and calls the source import stored procedure in Redshift. Optionally runs a Python transform and uploads transformed files to S3.

#### Usage

```bash
python source_import_cli.py \
  --client_name CLIENT \
  --layout_name VENDOR_DATATYPE_LAYOUT \
  --run_transform True \
  --run_load True
```

#### Arguments

- `--client_name` (required)
- `--layout_name` (required)
- `--vendor` (optional)  
  If not provided, it is inferred as the first segment of `layout_name` split by `_`.
- `--data_type` (optional)  
  If not provided, it is inferred as the second segment of `layout_name` split by `_`.
- `--database_name` (optional)  
  If not provided, it is inferred from `client_name`.
- `--pre_process_flag` (optional, default `False`)
- `--dev_bucket_flag` (optional, default `False`)
- `--run_transform` (optional, default `False`)
- `--run_load` (optional, default `False`)

#### Transform + Load

When `--run_transform True`:

- Reads delimited source files from:
  ```
  s3://{bucket}/{CLIENT}/PA/{stage}/{client}/{vendor}/{data_type}/{layout_name}/
  ```
- Applies a default row-by-row transform (trims whitespace, preserves columns)
- Writes to:
  ```
  s3://{bucket}/{CLIENT}/PA/{stage}/{client}/{vendor}/{data_type}/{layout_name}/transformed/
  ```

If `--run_load True`, the transformed output is uploaded to S3. If not, the transform runs locally and upload is skipped.

Fixed-length layouts are detected and skipped for transform.

### `stage_import_cli.py`

Loads staged files into Redshift with a stage-specific stored procedure.

#### Usage

```bash
python stage_import_cli.py
```

Follow the interactive prompts for:

- `data_type`
- `file_path`
- `database_name`
- `stage`

## Custom Transform Logic

To customize transformations, update `transform_row()` in `source_import_cli.py`:

```python
def transform_row(self, row, header):
    # Example: add a derived column
    row["new_col"] = "value"
    return row
```

Make sure your output row contains all columns in `header`.
