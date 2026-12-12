INSERT INTO events
WITH
    rand(1) % 100 AS weight,
    multiIf(weight < 55, 'view', weight < 80, 'click',
        weight < 90, 'add_to_cart', weight < 98, 'purchase', 'refund') AS kind
SELECT
    toDateTime('2026-09-01 00:00:00', 'UTC') + rand(2) % (91 * 86400),
    kind,
    rand(3) % 100000 + 1,
    ['RU', 'DE', 'US', 'BR', 'IN'][rand(4) % 5 + 1],
    if(kind IN ('view', 'click'), 0, toDecimal64(toUInt32(pow(randCanonical(5), 3) * 100000), 2) / 100)
FROM numbers(10000000)
