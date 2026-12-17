-- migration_04_audit_chain.sql (12/15/2026): a SHA256 record of who booked what.
--
-- Every audit_log row gets:
--   actor_key  = the SHA256 of the token the actor authenticated with (machines.token_hash), stamped at insert.
--                Rows written by the coordinator itself or by raw SQL have no token: actor_key '-'.
--   seal_seq, prev_hash, row_hash = a SHA256 hash chain, added by gpub_audit_seal() shortly after the row lands.
--                row_hash = sha256(prev_hash | seal_seq | id | ts | actor | actor_key | action | booking_id | before | after)
-- Sealed rows cannot be updated (and, as before, nothing can be deleted).
-- The booking path is untouched: the insert trigger is a lookup with no lock; chaining runs outside it.
-- Check the whole chain with: SELECT gpub_audit_verify();

ALTER TABLE audit_log ADD COLUMN IF NOT EXISTS actor_key text;
ALTER TABLE audit_log ADD COLUMN IF NOT EXISTS seal_seq  bigint;
ALTER TABLE audit_log ADD COLUMN IF NOT EXISTS prev_hash text;
ALTER TABLE audit_log ADD COLUMN IF NOT EXISTS row_hash  text;
CREATE UNIQUE INDEX IF NOT EXISTS audit_log_seal_seq_idx ON audit_log (seal_seq);
CREATE INDEX IF NOT EXISTS audit_log_unsealed_idx ON audit_log (id) WHERE row_hash IS NULL;

CREATE OR REPLACE FUNCTION gpub_audit_row_hash(prev text, seq bigint, r audit_log) RETURNS text
LANGUAGE sql STABLE AS $$
  SELECT encode(sha256(convert_to(concat_ws('|',
      prev, seq::text, r.id::text,
      to_char(r.ts AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),
      r.actor, coalesce(r.actor_key, '-'), r.action, coalesce(r.booking_id::text, '-'),
      coalesce(r.before::text, '-'), coalesce(r.after::text, '-')), 'UTF8')), 'hex')
$$;

-- who: stamp the actor's key fingerprint at insert (no lock, cannot block a booking)
CREATE OR REPLACE FUNCTION gpub_audit_actor_key() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  NEW.actor_key := coalesce((SELECT token_hash FROM machines WHERE machine = NEW.actor), '-');
  NEW.seal_seq := NULL; NEW.prev_hash := NULL; NEW.row_hash := NULL;   -- only the sealer sets these
  RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS audit_actor_key_trg ON audit_log;
CREATE TRIGGER audit_actor_key_trg BEFORE INSERT ON audit_log
  FOR EACH ROW EXECUTE FUNCTION gpub_audit_actor_key();

-- sealed rows are frozen
CREATE OR REPLACE FUNCTION gpub_audit_frozen() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF OLD.row_hash IS NOT NULL THEN
    RAISE EXCEPTION 'gpub: audit_log row % is sealed (SHA256 chain); it cannot be changed', OLD.id;
  END IF;
  RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS audit_frozen_trg ON audit_log;
CREATE TRIGGER audit_frozen_trg BEFORE UPDATE ON audit_log
  FOR EACH ROW EXECUTE FUNCTION gpub_audit_frozen();

-- the sealer: chains unsealed rows older than 30 s, in id order; returns how many it sealed
CREATE OR REPLACE FUNCTION gpub_audit_seal() RETURNS integer LANGUAGE plpgsql AS $$
DECLARE
  r audit_log; head text; n bigint; h text; cnt integer := 0;
BEGIN
  PERFORM pg_advisory_xact_lock(hashtext('gpub_audit_seal'));   -- sealers only; bookings never take it
  SELECT row_hash, seal_seq INTO head, n FROM audit_log WHERE seal_seq IS NOT NULL ORDER BY seal_seq DESC LIMIT 1;
  head := coalesce(head, repeat('0', 64)); n := coalesce(n, 0);
  FOR r IN SELECT * FROM audit_log WHERE row_hash IS NULL AND ts < now() - interval '30 seconds' ORDER BY id LOOP
    n := n + 1;
    h := gpub_audit_row_hash(head, n, r);
    UPDATE audit_log SET seal_seq = n, prev_hash = head, row_hash = h WHERE id = r.id;
    head := h; cnt := cnt + 1;
  END LOOP;
  RETURN cnt;
END $$;

-- the checker: recomputes every link; 'ok ...' or the first broken row
CREATE OR REPLACE FUNCTION gpub_audit_verify() RETURNS text LANGUAGE plpgsql STABLE AS $$
DECLARE
  r audit_log; head text := repeat('0', 64); n bigint := 0; unsealed bigint;
BEGIN
  FOR r IN SELECT * FROM audit_log WHERE seal_seq IS NOT NULL ORDER BY seal_seq LOOP
    n := n + 1;
    IF r.seal_seq <> n THEN RETURN format('BROKEN: gap before seal_seq %s (row %s)', r.seal_seq, r.id); END IF;
    IF r.prev_hash <> head THEN RETURN format('BROKEN: row %s prev_hash does not match row before it', r.id); END IF;
    IF r.row_hash <> gpub_audit_row_hash(head, n, r) THEN RETURN format('BROKEN: row %s contents changed after sealing', r.id); END IF;
    head := r.row_hash;
  END LOOP;
  SELECT count(*) INTO unsealed FROM audit_log WHERE row_hash IS NULL;
  RETURN format('ok: %s rows chained, head %s, %s waiting to be sealed', n, left(head, 16), unsealed);
END $$;
