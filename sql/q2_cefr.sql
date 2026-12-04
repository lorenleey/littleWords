-- Q2: How are lexical entries distributed by estimated CEFR (including unknown)?
SELECT cefr_group, SUM(entries) AS lexical_entries,
       SUM(frequency_matches) AS frequency_matches,
       ROUND(100.0 * SUM(entries) / SUM(SUM(entries)) OVER (), 2) AS pct_of_lexicon
FROM dm_vocabulary_analytics GROUP BY cefr_group
ORDER BY CASE cefr_group WHEN 'A1' THEN 1 WHEN 'A2' THEN 2 WHEN 'B1' THEN 3 WHEN 'B2' THEN 4 WHEN 'C1' THEN 5 WHEN 'C2' THEN 6 ELSE 7 END
