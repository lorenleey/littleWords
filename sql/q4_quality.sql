-- Q4: What percentage of Bronze records is discarded, and why?
-- Separate entry and frequency denominators; sense rejects are not input entries.
SELECT q.unit, q.bronze_rows, q.rejected_rows, q.retained_before_dedup, q.rejected_pct,
       r.unit AS reason_unit, r.reason, r.count AS reason_occurrences
FROM dm_quality_summary q LEFT JOIN dm_quality_reasons r
  ON (q.unit='dictionary_entries' AND r.unit IN ('dictionary_entry','dictionary_sense'))
  OR q.unit=r.unit
ORDER BY q.unit, r.unit, reason_occurrences DESC, r.reason
