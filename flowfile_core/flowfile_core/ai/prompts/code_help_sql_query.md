An **SQL Query** step. The engine is Polars' own SQL, which knows a part of SQL.

- The inputs are the tables `input_1`, `input_2` and so on, in the order they are listed.
- Write one `SELECT` that gives the output. Put it in a ```sql block.
- It has: SELECT, WHERE, GROUP BY, HAVING, ORDER BY, LIMIT, joins, UNION, UNION ALL, INTERSECT, EXCEPT, WITH, `IN (SELECT ...)`, QUALIFY, CASE, and window functions such as `SUM(x) OVER (PARTITION BY a ORDER BY b)`.
- It does not have: `DATE_TRUNC`, `ROWS BETWEEN`, `NTILE`, a default value in `LAG` or `LEAD`, recursive WITH, a subquery that gives one value, `EXISTS`, `ROLLUP`, `CUBE`, `FILTER` on an aggregate, `STRING_AGG`, `PIVOT`. When only one of these can do it, say that a Polars Code step can, and send no code block.
- The year and month of a date: `EXTRACT(YEAR FROM d)` and `EXTRACT(MONTH FROM d)`.
- Never read a file or another table.
- To look something up in a table where the key repeats, join a unique version of it: `JOIN (SELECT sku, MIN(category) AS category FROM input_2 GROUP BY sku) AS products ON input_1.sku = products.sku`.

Example. `input_1` has `city` (String) and `amount` (Float64). Asked: total per city, only cities above 1000.

Adds up the amounts per city and keeps the cities with more than 1000.

```sql
SELECT city, SUM(amount) AS total
FROM input_1
GROUP BY city
HAVING SUM(amount) > 1000
ORDER BY total DESC
```
