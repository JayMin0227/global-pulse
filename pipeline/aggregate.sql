WITH distinct_mentions AS (
    SELECT country_iso2, article_id, MIN(source_url) AS source_url,
           MIN(observed_at_utc) AS observed_at_utc
    FROM mentions
    GROUP BY country_iso2, article_id
), ranked AS (
    SELECT *, ROW_NUMBER() OVER (
        PARTITION BY country_iso2 ORDER BY observed_at_utc DESC, article_id
    ) AS link_rank
    FROM distinct_mentions
)
SELECT country_iso2, COUNT(*) AS unique_article_count,
       LIST(STRUCT_PACK(
           article_id := article_id,
           source_url := source_url,
           observed_at_utc := observed_at_utc
       ) ORDER BY link_rank) FILTER (WHERE link_rank <= 8) AS article_links
FROM ranked
GROUP BY country_iso2
ORDER BY country_iso2
