-- 100 couriers each for fleets A and B. Any other fleet has no couriers.
INSERT INTO couriers (fleet)
SELECT fleet FROM unnest(ARRAY['A', 'B']) AS fleet, generate_series(1, 100)
WHERE NOT EXISTS (SELECT 1 FROM couriers);
