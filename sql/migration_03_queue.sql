-- GPUB — migration 03 (v2): the work queue and the start gates. Applied AFTER schema.sql + migration_01 + migration_02.
-- Additive only; nothing dropped, nothing deleted. Safe to re-run. With the defaults below a v1 mesh behaves exactly as before.
--
-- The calendar (bookings) answers "who holds this GPU from 02:00 to 05:00". The queue answers "run this as soon as it is
-- safe, after that job succeeds, on whichever GPU is free". The coordinator turns a queued request into an ordinary
-- exclusive booking starting NOW only when every gate passes; from then on it is a normal booking (lease, job, extend,
-- release on exit), so the EXCLUDE constraint and capacity trigger still have the last word.

-- Per-resource start gates. NULL / 0 = gate off (v1 behaviour).
ALTER TABLE resources ADD COLUMN IF NOT EXISTS max_temp_c  numeric;               -- no queued start at or above this GPU temp
ALTER TABLE resources ADD COLUMN IF NOT EXISTS settle_s    integer NOT NULL DEFAULT 0 CHECK (settle_s >= 0);
                                                                                  -- quiet time after a job starts here before the
                                                                                  -- next queued start (a loading model's memory shows first)
ALTER TABLE resources ADD COLUMN IF NOT EXISTS reserve_gb  numeric CHECK (reserve_gb >= 0);
                                                                                  -- measured free memory minus this must cover need_gb;
                                                                                  -- NULL = no measured-memory gate
ALTER TABLE resources ADD COLUMN IF NOT EXISTS any_order   integer;               -- place in the 'any' pool (low first); NULL = not in it

CREATE TABLE IF NOT EXISTS queue (
  id             bigserial PRIMARY KEY,
  owner_machine  text NOT NULL REFERENCES machines(machine),
  name           text NOT NULL,
  target         text NOT NULL,                    -- a resource_id, a group resource_id, or 'any'
  mode           text NOT NULL DEFAULT 'exclusive' CHECK (mode IN ('exclusive','shared')),
                                                   -- shared = run beside a standing shared booking (e.g. a served model),
                                                   -- budget = need_gb; still one queued job per resource at a time
  need_gb        numeric NOT NULL DEFAULT 0 CHECK (need_gb >= 0),   -- measured-memory need; a group splits it evenly over members
  duration_min   integer NOT NULL CHECK (duration_min > 0 AND duration_min <= 10080),   -- estimate; the agent extends a running job
  priority       text NOT NULL DEFAULT 'background'
                 CHECK (priority IN ('critical','sweep','interactive','background')),
  after_ok       bigint[] NOT NULL DEFAULT '{}',   -- queue ids that must SUCCEED first; one failing skips this request
  after_end      bigint[] NOT NULL DEFAULT '{}',   -- queue ids that must END first, however they end (reports, cleanup)
  job            jsonb NOT NULL,                   -- same payload as bookings.job; the host agent runs it
  purpose        text NOT NULL DEFAULT '',
  grace_min      integer NOT NULL DEFAULT 5 CHECK (grace_min >= 0),
  state          text NOT NULL DEFAULT 'queued'
                 CHECK (state IN ('queued','placed','done','failed','skipped','cancelled')),
  wait_reason    text,                             -- why it has not started (shown in status / report)
  booking_id     bigint REFERENCES bookings(id),   -- set when placed
  placed_on      text,                             -- the resource it was placed on
  exit_code      integer,
  created_at     timestamptz NOT NULL DEFAULT now(),
  placed_at      timestamptz,
  ended_at       timestamptz,
  CONSTRAINT queue_placed_has_booking CHECK (state IN ('queued','skipped','cancelled') OR booking_id IS NOT NULL)
);
CREATE INDEX IF NOT EXISTS queue_state_idx ON queue (state, id);

-- Audit every queue state change, like bookings.
CREATE OR REPLACE FUNCTION queue_audit() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
  actor text := coalesce(nullif(current_setting('gpub.actor', true), ''), 'sql:' || current_user);
BEGIN
  IF TG_OP = 'INSERT' THEN
    INSERT INTO audit_log (actor, action, booking_id, before, after) VALUES (actor, 'queue_created', NULL, NULL, to_jsonb(NEW));
  ELSIF NEW.state <> OLD.state THEN
    INSERT INTO audit_log (actor, action, booking_id, before, after)
      VALUES (actor, 'queue_' || OLD.state || '_to_' || NEW.state, NEW.booking_id, to_jsonb(OLD), to_jsonb(NEW));
  END IF;
  RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS queue_audit_trg ON queue;
CREATE TRIGGER queue_audit_trg AFTER INSERT OR UPDATE ON queue FOR EACH ROW EXECUTE FUNCTION queue_audit();

DO $$ BEGIN
  EXECUTE 'DROP TRIGGER IF EXISTS no_delete_trg ON queue';
  EXECUTE 'CREATE TRIGGER no_delete_trg BEFORE DELETE ON queue FOR EACH ROW EXECUTE FUNCTION gpub_no_delete()';
END $$;
