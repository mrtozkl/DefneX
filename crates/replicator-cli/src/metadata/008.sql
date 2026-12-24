-- A single stream per management database. The queue is independent of
-- archival and cleanup. Only the exporter needs the HTTPS signing material.
CREATE TABLE defnex.siem_state (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    stream_id uuid NOT NULL DEFAULT gen_random_uuid(),
    destination text CHECK (destination ~ '^[0-9a-f]{64}$'),
    paused boolean NOT NULL DEFAULT true,
    issued bigint NOT NULL DEFAULT 0,
    head bytea NOT NULL DEFAULT decode(repeat('00',32),'hex') CHECK (octet_length(head)=32),
    delivered bigint NOT NULL DEFAULT 0 CHECK (delivered BETWEEN 0 AND issued),
    anchor bytea NOT NULL DEFAULT decode(repeat('00',32),'hex') CHECK (octet_length(anchor)=32),
    last_delivery_at timestamptz,
    CHECK (paused OR destination IS NOT NULL)
);
INSERT INTO defnex.siem_state DEFAULT VALUES;

CREATE TABLE defnex.siem_outbox (
    seq bigint PRIMARY KEY CHECK (seq>0),
    queued_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    payload text NOT NULL,
    digest bytea NOT NULL CHECK (octet_length(digest)=32)
);

CREATE FUNCTION defnex.queue_audit() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog AS $$
DECLARE item defnex.siem_state%ROWTYPE;
BEGIN
    -- Serialize allocation with commit. A sequence alone can expose a later
    -- transaction first, and rolled-back transactions would leave gaps.
    UPDATE defnex.siem_state SET issued=issued+1,
        head=sha256(head || int8send(issued+1) || convert_to(NEW.payload,'UTF8'))
        WHERE singleton AND destination IS NOT NULL RETURNING * INTO item;
    IF FOUND THEN
        INSERT INTO defnex.siem_outbox(seq,payload,digest) VALUES(item.issued,NEW.payload,item.head);
    END IF;
    RETURN NULL;
END $$;
CREATE TRIGGER queue_audit AFTER INSERT ON defnex.audit_events
    FOR EACH ROW EXECUTE FUNCTION defnex.queue_audit();

CREATE FUNCTION defnex.protect_audit() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog AS $$
BEGIN
    IF TG_TABLE_NAME='siem_state' AND TG_OP='UPDATE' THEN
        IF NEW.stream_id IS DISTINCT FROM OLD.stream_id
           OR (OLD.destination IS NOT NULL AND NEW.destination IS DISTINCT FROM OLD.destination)
           OR ((NEW.issued,NEW.head) IS DISTINCT FROM (OLD.issued,OLD.head) AND pg_trigger_depth()=1)
        THEN RAISE EXCEPTION 'protected SIEM stream' USING ERRCODE='42501';
        END IF;
        IF (NEW.delivered,NEW.anchor) IS DISTINCT FROM (OLD.delivered,OLD.anchor) THEN
            IF NEW.delivered<>OLD.delivered+1
               OR NOT EXISTS (SELECT FROM defnex.siem_outbox WHERE seq=NEW.delivered AND digest=NEW.anchor)
               OR NOT EXISTS (SELECT FROM pg_locks WHERE locktype='advisory' AND granted
                  AND pid=pg_backend_pid() AND classid=0 AND objid=160370008 AND objsubid=1)
            THEN RAISE EXCEPTION 'invalid delivery checkpoint' USING ERRCODE='42501';
            END IF;
        END IF;
        RETURN NEW;
    END IF;
    IF TG_TABLE_NAME='siem_outbox' AND TG_OP='INSERT' AND pg_trigger_depth()>1 THEN
        RETURN NEW;
    END IF;
    IF TG_TABLE_NAME='audit_events_archive' THEN
        IF NOT EXISTS (SELECT FROM defnex.siem_state WHERE destination IS NOT NULL) THEN
            IF TG_OP='DELETE' THEN RETURN OLD; END IF;
            RETURN NULL;
        END IF;
        -- Keep the existing cleanup path for verified, expired records without a hold.
        IF TG_OP='DELETE' THEN
            IF EXISTS (SELECT FROM pg_locks WHERE locktype='advisory' AND granted
                       AND pid=pg_backend_pid() AND classid=0 AND objid=160370003 AND objsubid=1)
               AND EXISTS (SELECT FROM defnex.cleanup_candidates c CROSS JOIN defnex.cleanup_policy p
                   WHERE c.kind='audit' AND c.record_id=OLD.event_id AND NOT c.held
                   AND (p.destination IS NULL OR p.destination=c.destination)
                   AND c.archived_at < now()-p.days*interval '24 hours') THEN
                RETURN OLD;
            END IF;
        END IF;
    END IF;
    IF TG_OP='DELETE' THEN
        IF TG_TABLE_NAME='siem_outbox' THEN
            IF EXISTS (SELECT FROM defnex.siem_state WHERE singleton AND delivered>=OLD.seq) THEN
                RETURN OLD;
            END IF;
        ELSIF TG_TABLE_NAME='audit_events' THEN
            IF EXISTS (SELECT FROM defnex.audit_events_archive a WHERE a.event_id=OLD.event_id
                AND a.recorded_at=OLD.recorded_at AND a.payload=OLD.payload) THEN
                RETURN OLD;
            END IF;
        END IF;
    END IF;
    RAISE EXCEPTION 'protected audit record' USING ERRCODE='42501';
END $$;
CREATE TRIGGER protect_siem_cursor BEFORE UPDATE ON defnex.siem_state
    FOR EACH ROW EXECUTE FUNCTION defnex.protect_audit();
CREATE TRIGGER protect_archive_rows BEFORE UPDATE OR TRUNCATE ON defnex.audit_events_archive
    FOR EACH STATEMENT EXECUTE FUNCTION defnex.protect_audit();
CREATE TRIGGER protect_archive_removal BEFORE DELETE ON defnex.audit_events_archive
    FOR EACH ROW EXECUTE FUNCTION defnex.protect_audit();
CREATE TRIGGER protect_siem_insert BEFORE INSERT ON defnex.siem_outbox
    FOR EACH ROW EXECUTE FUNCTION defnex.protect_audit();
CREATE TRIGGER protect_siem_state BEFORE TRUNCATE OR DELETE ON defnex.siem_state
    FOR EACH STATEMENT EXECUTE FUNCTION defnex.protect_audit();
CREATE TRIGGER protect_siem_rows BEFORE UPDATE OR TRUNCATE ON defnex.siem_outbox
    FOR EACH STATEMENT EXECUTE FUNCTION defnex.protect_audit();
CREATE TRIGGER protect_siem_pending BEFORE DELETE ON defnex.siem_outbox
    FOR EACH ROW EXECUTE FUNCTION defnex.protect_audit();
CREATE TRIGGER protect_audit_rows BEFORE UPDATE OR TRUNCATE ON defnex.audit_events
    FOR EACH STATEMENT EXECUTE FUNCTION defnex.protect_audit();
-- At statement end the archive CTE has inserted the exact original.
CREATE TRIGGER protect_audit_move AFTER DELETE ON defnex.audit_events
    FOR EACH ROW EXECUTE FUNCTION defnex.protect_audit();

-- Arguments are selected by the application. Never accept command lines,
-- error bodies, row data, configuration values or credentials.
CREATE FUNCTION defnex.internal_audit(origin text, operation text, job text, details jsonb, ok boolean)
RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog AS $$
DECLARE observed timestamptz := clock_timestamp();
BEGIN
    IF EXISTS (SELECT FROM defnex.siem_state WHERE singleton AND destination IS NOT NULL) THEN
        INSERT INTO defnex.audit_events(payload) VALUES(json_build_object(
            'type','defnex.audit','timestamp',observed,'timestamp_ms',floor(extract(epoch FROM observed)*1000)::bigint,
            'provider','postgres','actor',session_user,'role',origin,'method','INTERNAL','route',origin,
            'action',operation,'job_id',left(job,200),'target',details,'permission',NULL,
            'authorization','[]'::json,'resources','{}'::json,'changes','[]'::json,
            'status',CASE WHEN ok THEN 200 ELSE 500 END,
            'outcome',CASE WHEN ok THEN 'success' ELSE 'failed' END)::text);
    END IF;
END $$;

CREATE FUNCTION defnex.audit_worker() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog AS $$
DECLARE info jsonb;
BEGIN
    info := jsonb_build_object('run_id',NEW.run_id,'workspace_version',NEW.workspace_version,
        'takeover_of',NEW.takeover_of,'batches',NEW.batches_committed,'events',NEW.events_applied,
        'error_kind',NEW.error_kind);
    IF TG_OP='INSERT' OR NEW.state IS DISTINCT FROM OLD.state THEN
        PERFORM defnex.internal_audit('worker','worker.' || NEW.state,NEW.pipeline_id,info,
            NEW.state NOT IN ('error','interrupted'));
    END IF;
    IF TG_OP='UPDATE' THEN
        IF NEW.stop_requested AND NOT OLD.stop_requested THEN
            PERFORM defnex.internal_audit('worker','worker.stop_requested',NEW.pipeline_id,info,true);
        END IF;
        IF OLD.batch_error_at IS NULL AND NEW.batch_error_at IS NOT NULL THEN
            PERFORM defnex.internal_audit('worker','worker.batch_error',NEW.pipeline_id,info,false);
        END IF;
        IF OLD.dlq_at IS NULL AND NEW.dlq_at IS NOT NULL THEN
            PERFORM defnex.internal_audit('worker','worker.dlq',NEW.pipeline_id,info,false);
        END IF;
    END IF;
    RETURN NULL;
END $$;
CREATE TRIGGER worker_audit_start AFTER INSERT ON defnex.pipeline_runs
    FOR EACH ROW EXECUTE FUNCTION defnex.audit_worker();
CREATE TRIGGER worker_audit_change AFTER UPDATE ON defnex.pipeline_runs
    FOR EACH ROW WHEN (OLD.state IS DISTINCT FROM NEW.state OR OLD.stop_requested IS DISTINCT FROM NEW.stop_requested
        OR OLD.batch_error_at IS DISTINCT FROM NEW.batch_error_at OR OLD.dlq_at IS DISTINCT FROM NEW.dlq_at)
    EXECUTE FUNCTION defnex.audit_worker();
