-- GPUB — migration 08 (2.4): what a booking runs, and which containers are its own.
-- Applied AFTER schema.sql + migrations 01-03 and 05-07. Additive only; nothing dropped, nothing deleted. Safe to re-run.
--
-- model       the model the job runs ('qwen3-32b', 'llama-3.3-70b'), free text, optional: a job with no model leaves it NULL
--             and every listing says so plainly. Set with --model, or job.model in a queue request.
-- containers  names of the containers that belong to this booking. A GPU process inside one of them is the booked job, not a
--             squatter, even though a detached container is never a child of the job (its parent is the container runtime).
--             Copied onto every member of a group booking, so a rank started on another member is recognised there too.
ALTER TABLE bookings ADD COLUMN IF NOT EXISTS model text;
ALTER TABLE bookings ADD COLUMN IF NOT EXISTS containers text[] NOT NULL DEFAULT '{}';
