-- GPUB — migration 07 (2.4): named jobs and explicit group roles.
-- Applied AFTER schema.sql + migrations 01-03, 05 and 06. Additive only; nothing dropped, nothing deleted.
-- Why: a booking had a number but no name, so anyone reading the board could not tell what a GPU was running.
-- Before this, the group<->member link lived in pair_id and the convention "[<group> #N]" in the purpose text; which member carried the
-- job (the DRIVER) was implied by job IS NOT NULL. Dashboards saw the group row and the passive member with no heartbeat and called
-- them DOWN. This migration makes the facts columns: job_name (required info on every new booking), role, driver_booking_id.
ALTER TABLE bookings ADD COLUMN IF NOT EXISTS job_name text;                                   -- short human name: 'nightly-eval', 'summarize-docs', 'long-context-test'
ALTER TABLE bookings ADD COLUMN IF NOT EXISTS job_name_source text
  CHECK (job_name_source IN ('caller','derived','backfill'));                                   -- how the name was set
ALTER TABLE bookings ADD COLUMN IF NOT EXISTS role text NOT NULL DEFAULT 'single'
  CHECK (role IN ('single','group','driver','member'));                                         -- single GPU | the group row | the member that runs the job | a passive member (hold)
ALTER TABLE bookings ADD COLUMN IF NOT EXISTS driver_booking_id bigint REFERENCES bookings(id); -- group row and passive members -> the driver member's booking (its lease is theirs)
CREATE INDEX IF NOT EXISTS bookings_driver_idx ON bookings (driver_booking_id);
CREATE INDEX IF NOT EXISTS bookings_role_idx ON bookings (role);

-- Backfill the live and future rows so readers see roles at once (history rows too; harmless).
UPDATE bookings m SET role = CASE WHEN m.job IS NOT NULL THEN 'driver' ELSE 'member' END WHERE m.pair_id IS NOT NULL AND m.role = 'single';
UPDATE bookings g SET role = 'group' WHERE g.role = 'single' AND EXISTS (SELECT 1 FROM bookings m WHERE m.pair_id = g.id);
UPDATE bookings g SET driver_booking_id = d.id FROM bookings d WHERE d.pair_id = g.id AND d.role = 'driver' AND g.driver_booking_id IS NULL;
UPDATE bookings m SET driver_booking_id = d.id FROM bookings d WHERE d.pair_id = m.pair_id AND d.role = 'driver' AND m.role = 'member' AND m.driver_booking_id IS NULL;
-- A group whose job rides nowhere (interactive `gpub run` on the group row): the group row is its own driver.
UPDATE bookings g SET driver_booking_id = g.id WHERE g.role = 'group' AND g.driver_booking_id IS NULL;
UPDATE bookings m SET driver_booking_id = m.pair_id WHERE m.role = 'member' AND m.driver_booking_id IS NULL;
-- Names for existing rows: the job script's basename when there is a job, else the purpose's head.
UPDATE bookings SET job_name = left(regexp_replace(coalesce(
      (SELECT regexp_replace(split_part(trim(both '"' from (job->>'cmd')), ' ', 2), '^.*/', '') WHERE job IS NOT NULL AND job->>'cmd' LIKE 'bash %'),
      nullif(regexp_replace(purpose, '^\[[^]]*\]\s*', ''), ''), 'unnamed'), '\s+', ' ', 'g'), 64),
    job_name_source = 'backfill'
  WHERE job_name IS NULL;
