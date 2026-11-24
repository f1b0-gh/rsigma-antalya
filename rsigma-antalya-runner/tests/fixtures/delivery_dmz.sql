-- Owned fixture roles only. Production mappings/grants belong to the host.
CREATE ROLE rsigma_writer_dmz;
CREATE ROLE rsigma_delivery_dmz;
CREATE ROLE rsigma_reader_dmz;
CREATE ROLE rsigma_reader_core;
INSERT INTO rsigma_alerting.principals VALUES
    ('rsigma_writer_dmz','dmz'),('rsigma_delivery_dmz','dmz');
GRANT USAGE ON SCHEMA rsigma_alerting TO rsigma_writer_dmz,rsigma_delivery_dmz;
GRANT EXECUTE ON FUNCTION rsigma_alerting.authorized_tenant(name) TO rsigma_writer_dmz,rsigma_delivery_dmz;
GRANT SELECT,INSERT ON rsigma_alerting.tenants,rsigma_alerting.alerts,
    rsigma_alerting.run_hits,rsigma_alerting.outbox TO rsigma_writer_dmz;
-- FOR UPDATE admission locking needs an UPDATE privilege; max_pending stays
-- administrator-only. RLS prevents changing tenant to a different scope.
GRANT UPDATE(tenant) ON rsigma_alerting.tenants TO rsigma_writer_dmz;
GRANT SELECT,INSERT,UPDATE ON rsigma_alerting.streams,rsigma_alerting.runs,
    rsigma_alerting.attempts TO rsigma_writer_dmz;
GRANT SELECT ON rsigma_alerting.alerts TO rsigma_delivery_dmz;
GRANT SELECT,UPDATE ON rsigma_alerting.outbox TO rsigma_delivery_dmz;
GRANT SELECT,INSERT ON rsigma_alerting.delivery_profiles TO rsigma_delivery_dmz;
GRANT SELECT,INSERT ON public.alerts TO rsigma_delivery_dmz;
GRANT USAGE ON SEQUENCE public.alerts_id_seq TO rsigma_delivery_dmz;
GRANT SELECT ON public.alerts TO rsigma_reader_dmz,rsigma_reader_core;
ALTER TABLE public.alerts ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.alerts FORCE ROW LEVEL SECURITY;
CREATE POLICY delivery_dmz ON public.alerts TO rsigma_delivery_dmz
    USING(host_group='dmz') WITH CHECK(host_group='dmz');
CREATE POLICY read_dmz ON public.alerts FOR SELECT TO rsigma_reader_dmz USING(host_group='dmz');
CREATE POLICY read_core ON public.alerts FOR SELECT TO rsigma_reader_core USING(host_group='core');
