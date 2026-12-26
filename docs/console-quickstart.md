# Replicate PostgreSQL orders in the web console

Use the browser to connect two tables, map their columns and run a pipeline. You will see order `42` arrive as `received`, stop the pipeline, then watch it catch up to `shipped` after a restart. You can do this without writing a pipeline file. Select any screenshot to open it at full size.

## Before you start

- Open your test console and sign in as a workspace administrator. For a local installation, see [Start the console](console.md#start-the-console). Use a fresh workspace with automatic starts off.
- Use a disposable PostgreSQL database with **logical replication** enabled. Have its host, port, database name and credentials ready. The two connections in this exercise point to the same database.
- Ask the database owner to [prepare the test database](#prepare-the-test-database) in a SQL editor, or use the [disposable Docker setup](quickstart.md#start-a-disposable-source). If the lab is ready, go straight to **Connections**. Use the database editor for test data and to check the actual destination row.

> **Starting with the sample?** Only in a fresh, disposable workspace showing **Sample workspace**, open **Pipelines → Edit pipeline** (pencil) on `orders-sync`. Choose **Delete** and confirm. Then open **Connections** and delete the two sample entries `oracle-prod` and `pg-analytics` the same way. The pipeline must go first because it references both connections. Skip this step for an empty or existing workspace.

## 1. Save two connections

1. Choose **Connections → New connection**. Enter `orders_source` as **Identifier** and select **PostgreSQL** as **Engine**.
2. Fill in **Host**, **Port**, **Database**, **Username** and **Password**. Use the address reachable from the DefneX server. The screenshot uses a temporary local port and a disposable database owner. Use your own port and dedicated accounts on shared systems.
3. Choose **Apply changes**. Repeat with **New connection** and the identifier `orders_target`, using the same database for this lab.
4. Check that both names appear in **Connections**. In the top bar choose **Validate**, then **Save changes**. Wait for **Workspace saved** before opening the pipeline editor.

![New PostgreSQL connection for orders_source with the password field left blank for the screenshot](ui-orders-connection.png)

**Apply changes** updates your draft. **Validate** checks the configuration. **Save changes** makes the connections available to the table picker. Browsing the catalog and running the pipeline exercise database access.

## 2. Create the pipeline

Open **Pipelines → New pipeline**. Set these fields and keep the editor open for the mapping step.

| Field | Value |
| --- | --- |
| Identifier | `demo_orders` |
| Source / Target | `orders_source` / `orders_target` |
| Replication slot / Publication | `demo_slot` / `demo_pub` |
| Batch size | `1` so the first change commits on its own |
| Start mode | **CDC only** because the slot already contains the insert |
| Checkpoint path | Leave blank to generate a path from the identifier in file mode |

![New pipeline with PostgreSQL source options, batch size 1 and CDC only selected](ui-orders-settings.png)

## 3. Map the tables

1. Scroll to **Mappings**. Choose **Source schema** `public` and **Source table / collection** `orders`.
2. Choose **Target schema** `public`. Replace the suggested target name with **Target table / collection** `orders_copy`. Check the route reads `public.orders → public.orders_copy` before saving. Writing to the published source table can create a loop.
3. Choose **Auto-map**. Check that `id` maps to `id`, `status` maps to `status`, and only `id` has **Key** checked. Leave **No mask** on both rows and select **Only copy listed columns**.
4. Choose **Apply changes → Validate → Save changes**. In **Overview**, select `demo_orders` on the **Replication map** to check the route.

![Table mapping from public.orders to public.orders_copy with two columns and id as the key](ui-orders-mapping.png)

If the picker says **Save this connection to browse its catalog**, close the editor, save the connections and reopen it. For **Manual entry**, type the schema and table names, then use **Add column** to enter each source and target pair. See [catalog access and column mapping](console.md#visual-column-mapping).

## 4. Start and inspect a checkpoint

The new pipeline starts in **Idle**. Check the two connection names and locate the start button under **Actions**.

![Overview showing the saved demo_orders route and the triangle, clock and pencil actions](ui-orders-overview.png)

1. In **Pipelines**, find `demo_orders` and choose **Start pipeline** (triangle). Wait for **Running** and at least one event. Use **Refresh status** if polling is paused.
2. Select the pipeline name. Check **Mappings** and **Checkpoint**. Look for `pipeline_id` = `demo_orders`, slot `demo_slot` and `events_applied` = `1`. Note the `commit_lsn`, which identifies the source commit. Its value varies by database.
3. In your database editor, open **public.orders_copy** or run the query below. Expect one row with `42` and `received`.

```sql
SELECT id, status FROM public.orders_copy WHERE id = 42;
```

![Running demo_orders with one event, the table mapping and the first saved PostgreSQL checkpoint](ui-orders-checkpoint.png)

## 5. Stop, change an order and resume

1. Close the details panel. Choose **Stop pipeline** (square), confirm **Stop** and wait for **Stopped**.
2. In the database editor, change the **source** row in `public.orders` and commit the edit. The following statement works with autocommit on.

   ```sql
   UPDATE public.orders SET status = 'shipped' WHERE id = 42;
   ```

3. Check that the target still says `received`. In **Pipelines**, choose **Start pipeline** on the same row. Leave **Reset checkpoint** untouched.
4. Reopen `demo_orders`. The checkpoint should now show a later `commit_lsn` and `events_applied` = `2`. Refresh the destination query. Expect a single row with `42` and `shipped`.

In this example [Metrics → Worker activity](observability.md#read-the-metrics-screen) shows **1** event for the second run. The checkpoint counts **2** across both runs, one insert and one update.

If the result differs, [check the status, mapping and slot](troubleshooting.md#the-worker-starts-but-no-rows-arrive) before restarting.

## Finish the lab

Stop `demo_orders` and wait for **Stopped**. Retire the disposable workspace and database, including their test credentials. If you keep the database, have its owner remove the lab's inactive slot and publication after confirming no other consumer needs them. An unused slot can retain WAL.

Next, try [masking a column](console.md#visual-column-mapping), [copying existing rows](recovery.md#initial-copy-and-recovery) or [scheduling a start](pipeline-operations.md#scheduled-starts).

## Prepare the test database

Use a fresh PostgreSQL 16 lab with `wal_level = logical`. The database owner needs permission to set up a publication and logical slot. The source login needs replication and table access, and the target login needs write access. Run each block separately in the same database with autocommit on. Publish only the source table.

```sql
CREATE TABLE public.orders (id integer PRIMARY KEY, status text NOT NULL);
CREATE TABLE public.orders_copy (LIKE public.orders INCLUDING ALL);
CREATE PUBLICATION demo_pub FOR TABLE public.orders;
```

Create the slot **before** inserting the row so CDC can read it.

```sql
SELECT pg_create_logical_replication_slot('demo_slot', 'pgoutput');
```

```sql
INSERT INTO public.orders VALUES (42, 'received');
```

Return to [Save two connections](#1-save-two-connections). If you already prepared the tables in the [Docker tutorial](quickstart.md#start-a-disposable-source), skip these SQL blocks and use a single worker for the slot.
