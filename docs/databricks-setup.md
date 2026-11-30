# databricks setup on mac

1. install CLI

   ```sh
   brew tap databricks/tap
   brew install databricks
   ```

2. log into workspace

   ```sh
   databricks auth login --host https://dbc-537d718c-4921.cloud.databricks.com
   ```

3. set profile name to `DEFAULT`

4. approve in browser

5. verify

   ```sh
   databricks current-user me
   ```

## how it works

```txt
your laptop (python)                      Databricks serverless
  df.groupBy(...).count()   -- plan -->   Spark executes on the 20M rows
  print(result)            <-- rows --    sends back only the small result
```

PySpark DataFrames are lazy. Calling groupBy or filter only builds a query plan, and no data moves. Connect sends that plan over gRPC (the Spark Connect protocol) to serverless, which runs it next to the data. Only small results like .show() or .collect() come back. so counting 20M rows takes seconds and no data ever lands locally.

the git folder is a shared copy, changed only through push and pull. iterate with the extension, merge with git

## where to run in the web ui

- data is shared. both copies read and write the same tables and volumes in `workspace.profitable` and `dataset`
- `.bundle/CS483-Project/dev/files` is your latest local code, synced on save, private. run from here while building
- `CS483-Project` git folder is the committed branch, shared. run from here after merge
- ad hoc sql works from anywhere
- do not edit in `.bundle` from the web ui, the next vscode save overwrites it, so work is deleted
