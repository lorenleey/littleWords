-- Q3: Which pages in the English Wiktionary edition receive most captured edits?
-- No inference about language of a page or corpus usage; window = capture history.
SELECT title, count AS editorial_events, bot_events, new_pages
FROM dm_wiktionary_activity ORDER BY editorial_events DESC, title LIMIT 10
