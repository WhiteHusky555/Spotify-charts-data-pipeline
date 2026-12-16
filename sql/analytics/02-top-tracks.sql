-- Какие треки чаще всего входили в топ-10 разных стран за весь загруженный период?
-- Один день в топ-10 трёх стран даёт три попадания. Число прослушиваний здесь не измеряется.
WITH leaders AS
(
    SELECT spotify_id, countIf(top10_markets > 0) AS days_in_top10,
           sum(top10_markets) AS country_days, max(top10_markets) AS peak_countries
    FROM data_marts.track_daily_view
    GROUP BY spotify_id
    HAVING country_days > 0
    ORDER BY country_days DESC, spotify_id
    LIMIT 10
)
SELECT l.spotify_id, t.title, t.artist_names, l.country_days, l.days_in_top10, l.peak_countries
FROM leaders AS l
INNER JOIN
(
    SELECT spotify_id, argMax(name, snapshot_date) AS title, argMax(artists, snapshot_date) AS artist_names
    FROM storage.spotify_clean
    WHERE spotify_id IN (SELECT spotify_id FROM leaders)
    GROUP BY spotify_id
) AS t USING (spotify_id)
ORDER BY l.country_days DESC, l.spotify_id;
