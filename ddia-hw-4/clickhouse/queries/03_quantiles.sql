SELECT country, arrayMap(x -> round(x, 2), quantiles(0.5, 0.9, 0.99)(amount)) AS quantiles_amount
FROM events
GROUP BY country
ORDER BY country
