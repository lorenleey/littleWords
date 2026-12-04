-- Q1: Which POS dominate the 1000 most frequent matched lexical entries?
-- Only entries with matched frequency; deterministic ordering of ties.
WITH top_entries AS (
  SELECT word, pos, upos, rank FROM dm_lexical_explorer
  WHERE rank IS NOT NULL ORDER BY rank, word, pos LIMIT 1000
)
SELECT upos, COUNT(*) AS lexical_entries,
       ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS pct_of_top
FROM top_entries GROUP BY upos ORDER BY lexical_entries DESC, upos
