-- +migrations NoTransaction
-- +migrations Up
CREATE UNIQUE INDEX CONCURRENTLY identity_outbox_canonical_event_id
 ON public.identity_outbox_bindings(canonical_event_id)
 WHERE canonical_event_id IS NOT NULL;

-- +migrations Down
DO $$ BEGIN
 RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='canonical event identity downgrade unsupported';
END $$;
