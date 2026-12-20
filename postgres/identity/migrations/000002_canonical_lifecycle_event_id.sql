-- +migrations Up
SET LOCAL lock_timeout = '2s';
ALTER TABLE public.identity_outbox_bindings
 ADD COLUMN canonical_event_id text COLLATE "C",
 ADD CONSTRAINT identity_outbox_canonical_event_id_valid CHECK
 (canonical_event_id IS NULL OR
  (canonical_event_id ~ '^[A-Za-z0-9_-]{21}[AQgw]$' AND canonical_event_id <> repeat('A',22))) NOT VALID;

COMMENT ON COLUMN public.identity_outbox_bindings.canonical_event_id IS
 'Optional original canonical event identity; retained with existing command/index binding after payload pruning';

-- +migrations Down
DO $$ BEGIN
 RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='canonical event identity downgrade unsupported';
END $$;
