-- GPUB — migration 06 (2.3): follow-ups. Applied AFTER schema.sql + migrations 01-03 and 05 (04, the audit chain, is optional).
-- Additive only; nothing dropped, nothing deleted. Safe to re-run.
--
-- A job that did not finish its work must never look like one that did. Every job end that is not a clean finish
-- opens ONE follow-up row (per booking) that stays visible in `gpub followups`, `gpub status` and the report until it
-- is resolved: by a later attempt that succeeds (automatic) or by a person (`gpub followups resolve`).
--
-- kind:
--   cut_off     the job was stopped before it finished: SIGTERM at slot end, exit 143 / -15, or exit 124 (a timeout)
--   more_work   the job exited 75 (EX_TEMPFAIL): "I stopped cleanly at a checkpoint, run me again"
--   done_check  the job exited 0 but its job.done_check said the work is not complete
--   failed      any other non-zero exit
--   lost        the booking ended and no exit was ever reported (agent down or restarted)
--
-- A job booked with job.rebook = N is re-queued automatically (same command, same GPU or group, same length) for the
-- kinds in job.rebook_on (default cut_off, more_work, done_check), at most N times; each attempt is its own booking.

CREATE TABLE IF NOT EXISTS followups (
  id               bigserial PRIMARY KEY,
  booking_id       bigint NOT NULL REFERENCES bookings(id),      -- the booking whose job ended (a group's driver member)
  job_id           bigint REFERENCES jobs(id),
  root_booking_id  bigint NOT NULL REFERENCES bookings(id),      -- the first booking of this piece of work
  attempt          integer NOT NULL DEFAULT 0 CHECK (attempt >= 0),   -- 0 = the original run, 1.. = rebooks
  resource_id      text NOT NULL,                                -- where it ran (the group, for a group booking)
  owner_machine    text NOT NULL REFERENCES machines(machine),
  kind             text NOT NULL CHECK (kind IN ('cut_off','more_work','done_check','failed','lost')),
  exit_code        integer,
  detail           text NOT NULL DEFAULT '',
  log_path         text,
  state            text NOT NULL DEFAULT 'open' CHECK (state IN ('open','rebooked','resolved')),
  rebook_queue_id  bigint REFERENCES queue(id),                  -- set when state = 'rebooked'
  resolved_by      text,
  resolved_note    text,
  created_at       timestamptz NOT NULL DEFAULT now(),
  resolved_at      timestamptz
);
CREATE UNIQUE INDEX IF NOT EXISTS followups_booking_uq ON followups (booking_id);
CREATE INDEX IF NOT EXISTS followups_state_idx ON followups (state, id);
CREATE INDEX IF NOT EXISTS followups_root_idx ON followups (root_booking_id);

CREATE OR REPLACE FUNCTION followups_audit() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
  actor text := coalesce(nullif(current_setting('gpub.actor', true), ''), 'sql:' || current_user);
BEGIN
  IF TG_OP = 'INSERT' THEN
    INSERT INTO audit_log (actor, action, booking_id, before, after) VALUES (actor, 'followup_opened', NEW.booking_id, NULL, to_jsonb(NEW));
  ELSIF NEW.state <> OLD.state THEN
    INSERT INTO audit_log (actor, action, booking_id, before, after)
      VALUES (actor, 'followup_' || OLD.state || '_to_' || NEW.state, NEW.booking_id, to_jsonb(OLD), to_jsonb(NEW));
  END IF;
  RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS followups_audit_trg ON followups;
CREATE TRIGGER followups_audit_trg AFTER INSERT OR UPDATE ON followups FOR EACH ROW EXECUTE FUNCTION followups_audit();

DO $$ BEGIN
  EXECUTE 'DROP TRIGGER IF EXISTS no_delete_trg ON followups';
  EXECUTE 'CREATE TRIGGER no_delete_trg BEFORE DELETE ON followups FOR EACH ROW EXECUTE FUNCTION gpub_no_delete()';
END $$;
